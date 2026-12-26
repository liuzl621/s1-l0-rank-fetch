"""编排：检索 → 下载 ZIP → 解压 dat → 取 rank/noise → 写 H5。

下载、解码、入库三段流水线：下载批内持续在后台进行，每凑齐若干景先并行
解压+解码，再由单线程写 H5（h5py 不并发写）。外加三样**不改变业务口径**的横向能力：

· 日志：全量写文件，终端只留 WARNING + 里程碑（``logsetup``）；
· 心跳：阶段边界 / 每块数据打点；停滞超阈值即告警并**停止刷新心跳**，由 monitor 杀掉重启；
· 容错：单景失败不拖累整批 → 连续网络失败熔断冷却 → 全部日期跑完后再补跑若干轮（``breaker``）。

失败即删：ZIP 与 dat 处理完（或失败）立刻删除，不做断点续传；
``keep_zip_dir`` 仅在显式配置时把整包移到另一个目录留档。
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field

import numpy as np

from . import auth as auth_mod
from . import breaker as breaker_mod
from . import catalog, download, extract, l0rules, logsetup
from .config import POLARIZATIONS, SWATH_NUMBERS, SWATHS, RunConfig
from .h5store import H5Store
from .watchdog import Heartbeat, ensure_single_instance

logger = logging.getLogger(__name__)

# 凑齐多少景开始并行解码（B 阶段）。下载线程在 B/C 期间继续跑。
DECODE_GROUP_SIZE = 4


# ---------------------------------------------------------------------------
# 对外入口
# ---------------------------------------------------------------------------
def run(cfg: RunConfig, limit: int | None = None) -> Counter:
    """执行一次下载运行，返回 ``ok`` / ``failed`` / ``skipped`` 计数。

    Args:
        limit: 每天只处理前 N 个景（冒烟/试跑用），None = 全部。
    """
    if not logsetup.is_configured():
        logsetup.setup_pipeline_logging(cfg)
    cfg.prepare_dirs()
    ensure_single_instance(cfg.heartbeat_file)
    _clean_temp_dirs(cfg)

    hb = Heartbeat(cfg.heartbeat_file, interval=cfg.heartbeat_interval,
                   ui_interval=cfg.ui_heartbeat_interval, stall_timeout=cfg.stall_timeout)
    hb.start()
    try:
        return _run(cfg, limit, hb)
    finally:
        hb.stop()


def _run(cfg: RunConfig, limit: int | None, hb: Heartbeat) -> Counter:
    logsetup.ui("启动 %s 下载链路（业务日志：%s）", cfg.satellite.upper(),
                logsetup.current_log_path())
    logsetup.ui("%s", cfg.describe())

    auth = auth_mod.Auth()
    store = H5Store(cfg.h5temp_dir)
    h5_paths = cfg.all_h5_paths()
    skipped = _read_skipped(cfg.skipped_file)
    breaker = breaker_mod.Breaker(cfg.breaker_threshold, cfg.breaker_cooldown,
                                  cfg.breaker_max_cooldown)

    done: set[str] = set()
    failed: dict[str, catalog.Scene] = {}
    skipped_now: set[str] = set()
    catalog_failed = 0

    def consume(items: list[catalog.Scene]) -> None:
        """下载一批景；每凑齐 4 景先并行解码（B），再单线程写 H5（C）。

        主线程做 B/C 时，本批剩余下载任务在后台继续，A/B 天然重叠。
        """
        ready: list[tuple[catalog.Scene, str]] = []

        def flush() -> None:
            if not ready:
                return
            for scene, status, detail in _process_group(ready, cfg, store, hb, skipped):
                if status == "failed":
                    failed[scene.name] = scene
                    logger.error("%s 处理失败：%s", scene.name, detail)
                    continue
                done.add(scene.name)
                failed.pop(scene.name, None)
                if status == "skipped":
                    skipped_now.add(scene.name)
            ready.clear()

        for scene, zip_path, error, is_network in _download_batch(items, cfg, auth, hb):
            if error:
                failed[scene.name] = scene
                logger.error("%s 下载失败：%s", scene.name, error)
                if is_network:
                    breaker.record_failure()
                hb.advance()
                continue
            breaker.record_success()
            ready.append((scene, zip_path))
            if len(ready) >= DECODE_GROUP_SIZE:
                flush()
        flush()
        _respect_breaker(cfg, breaker, hb)

    day_count = len(cfg.dates)
    for day_idx, day in enumerate(cfg.dates, start=1):
        hb.enter("catalog", str(day))
        scenes = _search_day(cfg, day)
        if scenes is None:
            catalog_failed += 1       # 检索失败也要让退出码反映出来（monitor 不再重试，人工看日志）
            continue
        todo = [s for s in scenes
                if s.name not in skipped and not store.scene_done(h5_paths, s.name)]
        if limit is not None:
            todo = todo[:limit]
        hb.begin_phase(f"第 {day_idx}/{day_count} 天", len(todo))
        logsetup.ui("第 %d/%d 天 %s：待处理 %d 景（已入库/已跳过 %d 景）",
                    day_idx, day_count, day, len(todo), len(scenes) - len(todo))

        for batch_idx, batch in enumerate(_batched(todo, cfg.window), start=1):
            logger.info("============== 第 %d 批：%d 景 ==============", batch_idx, len(batch))
            consume(batch)

    for round_idx in range(1, cfg.retry_rounds + 1):
        if not failed:
            break
        wait = cfg.retry_round_interval * (2 ** (round_idx - 1))
        logsetup.ui("第 %d 轮补跑：%d 景待重试，等待 %.0f 分钟后开始",
                    round_idx, len(failed), wait / 60)
        hb.pause(wait + 60, f"第 {round_idx} 轮补跑等待")
        _sleep(wait)
        hb.resume()
        hb.begin_phase(f"第 {round_idx} 轮补跑", len(failed))
        consume(list(failed.values()))

    counters: Counter = Counter(ok=len(done), failed=len(failed),
                                skipped=len(skipped_now), catalog_failed=catalog_failed)
    extra = f"（另有 {catalog_failed} 天检索失败）" if catalog_failed else ""
    logsetup.ui("本次运行结束：成功 %d 景 / 失败 %d 景 / 永久跳过 %d 景%s",
                counters["ok"], counters["failed"], counters["skipped"], extra)
    logsetup.ui("业务日志：%s", logsetup.current_log_path())
    if failed:
        logger.warning("仍失败的景（不写 status，下次运行会自动补）：%s",
                       ", ".join(sorted(failed)))
    return counters


# ---------------------------------------------------------------------------
# 检索（带硬超时：ASF 卡住时只跳过这一天，不终止整次运行）
# ---------------------------------------------------------------------------
def _search_day(cfg: RunConfig, day) -> list[catalog.Scene] | None:
    try:
        return _call_with_deadline(cfg.stall_timeout, catalog.search, cfg.satellite, day)
    except TimeoutError:
        logger.error("%s 检索超时（>%.0fs），跳过该日期", day, cfg.stall_timeout)
        logsetup.ui("✗ %s 检索超时，跳过该日期", day)
    except catalog.CatalogError as exc:
        logger.error("%s 检索失败：%s", day, exc)
        logsetup.ui("✗ %s 检索失败：%s", day, exc)
    return None


def _call_with_deadline(timeout: float, fn, *args, **kwargs):
    """在守护线程里执行 ``fn``，超时即放弃。

    线程无法被强杀，超时后它随进程结束一起消失（daemon）；对"检索卡在 socket 上"
    这类场景，这是唯一不污染主流程的做法。
    """
    box: dict = {}

    def runner() -> None:
        try:
            box["value"] = fn(*args, **kwargs)
        except BaseException as exc:                     # 交给主线程重抛
            box["error"] = exc

    thread = threading.Thread(target=runner, name="deadline-call", daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise TimeoutError(f"{getattr(fn, '__name__', fn)} 超过 {timeout:.0f}s 未返回")
    if "error" in box:
        raise box["error"]
    return box["value"]


# ---------------------------------------------------------------------------
# 下载阶段（景级并发 + 单景重试）
# ---------------------------------------------------------------------------
def _download_batch(batch: list[catalog.Scene], cfg: RunConfig, auth: auth_mod.Auth,
                    hb: Heartbeat):
    """并发下载一批景，**完成一个处理一个**；产出 ``(景, zip, 错误, 是否网络类)``。"""
    with ThreadPoolExecutor(max_workers=cfg.window) as pool:
        futures = {pool.submit(_download_one, scene, cfg, auth, hb): scene for scene in batch}
        for future in as_completed(futures):
            scene = futures[future]
            zip_path, error, is_network = future.result()
            yield scene, zip_path, error, is_network


def _download_one(scene: catalog.Scene, cfg: RunConfig, auth: auth_mod.Auth,
                  hb: Heartbeat):
    """下载单个景的整包 ZIP，返回 ``(路径, None, False)`` 或 ``(None, 错误, 是否网络类)``。"""
    zip_path = os.path.join(cfg.zip_dir, f"{scene.name}.zip")
    last_error = ""
    last_is_network = False
    for attempt in range(1, cfg.max_attempts + 1):
        hb.enter("download", scene.name)
        try:
            cookies = auth.ensure(scene.url)
            download.download_zip(scene.url, zip_path, cookies, cfg.threads_per_file,
                                  on_bytes=hb.tick_bg)
            hb.tick_bg()
            return zip_path, None, False
        except auth_mod.AuthError as exc:
            return None, f"AuthError: {exc}", False
        except download.DownloadError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            last_is_network = isinstance(
                exc, (download.NetworkFailure, download.DeadlineExceeded))
            if isinstance(exc, download.NetworkFailure) and "鉴权" in str(exc):
                try:
                    auth.refresh(scene.url)
                except auth_mod.AuthError as auth_exc:
                    return None, f"AuthError: {auth_exc}", False
            if not exc.retryable or attempt == cfg.max_attempts:
                return None, last_error, last_is_network
            delay = cfg.retry_backoff * attempt
            logger.warning("%s 第 %d/%d 次下载失败（%s），%.0fs 后重试",
                           scene.name, attempt, cfg.max_attempts, last_error, delay)
            hb.pause(delay + 30, "下载重试退避")     # 退避期不算卡死
            _sleep(delay)
    return None, last_error or "未知下载失败", last_is_network


def _respect_breaker(cfg: RunConfig, breaker: breaker_mod.Breaker, hb: Heartbeat) -> None:
    """熔断打开时在批次之间冷却等待（不丢弃队列，冷却后继续原进度）。"""
    if not breaker.cooling:
        return
    remain = breaker.remaining()
    logger.warning("连续 %d 景网络失败，进入冷却：%.0fs", breaker.failures, remain)
    logsetup.ui("⚠ 连续 %d 景网络失败，冷却 %.1f 分钟后继续（队列不丢）",
                breaker.failures, remain / 60)
    hb.pause(remain + 60, "熔断冷却")
    _sleep(remain)
    breaker.half_open()                              # 半开：放一次试探
    hb.resume()


# ---------------------------------------------------------------------------
# 解码 + 入库阶段：4 景一组，B 并行解码、C 单线程写 H5
# ---------------------------------------------------------------------------
@dataclass
class _PolarData:
    """一个极化解码后的待写数据（只驻留内存，不落临时文件）。"""
    rank: dict[str, dict[str, np.ndarray]]
    noise: dict[str, dict[str, np.ndarray]]
    scene_attrs: dict[str, str]


@dataclass
class _ScenePayload:
    scene: catalog.Scene
    polar: dict[str, _PolarData] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    no_dat: int = 0


def _process_group(items: list[tuple[catalog.Scene, str]], cfg: RunConfig,
                   store: H5Store, hb: Heartbeat,
                   skipped: set[str]) -> list[tuple[catalog.Scene, str, str]]:
    """一组已下载的景：B 并行解压+解码，C 单线程写 H5。"""
    logger.info("============== 解码组：%d 景 ==============", len(items))
    hb.foreground("decode", f"{len(items)} 景")
    try:
        with ThreadPoolExecutor(max_workers=len(items), thread_name_prefix="decode") as pool:
            futures = [pool.submit(_decode_scene, scene, zip_path, cfg, hb)
                       for scene, zip_path in items]
            payloads = [future.result() for future in as_completed(futures)]
    finally:
        hb.end_foreground()

    results: list[tuple[catalog.Scene, str, str]] = []
    for payload in payloads:
        hb.foreground("write", payload.scene.name)
        try:
            status, detail = _write_scene_payload(payload, cfg, store, hb, skipped)
        finally:
            hb.end_foreground()
        hb.advance()
        results.append((payload.scene, status, detail))
    return results


def _decode_scene(scene: catalog.Scene, zip_path: str, cfg: RunConfig,
                  hb: Heartbeat) -> _ScenePayload:
    """解压并解码一个景的两个极化；所有异常都收敛到 payload.errors。"""
    payload = _ScenePayload(scene=scene)
    try:
        for polar in POLARIZATIONS:
            try:
                dat_path = extract.extract_dat(zip_path, cfg.satellite, polar, cfg.dat_dir,
                                               on_bytes=hb.tick)
            except extract.NoTargetError as exc:
                payload.no_dat += 1
                payload.errors.append(str(exc))
                continue
            except OSError as exc:
                payload.errors.append(f"解压失败({polar}): {exc}")
                continue

            try:
                payload.polar[polar] = _decode_polar(scene, dat_path, polar, cfg.satellite)
            except Exception as exc:
                payload.errors.append(f"{polar}: {type(exc).__name__}: {exc}")
                logger.exception("%s 解码 %s 失败", scene.name, polar)
            finally:
                _remove(dat_path)
    except Exception as exc:                          # 单景意外不拖垮整组
        payload.errors.append(f"{type(exc).__name__}: {exc}")
        logger.exception("%s 解码阶段异常", scene.name)
    finally:
        _keep_or_drop_zip(zip_path, cfg)

    hb.tick()
    return payload


def _decode_polar(scene: catalog.Scene, dat_path: str, polar: str,
                  satellite: str) -> _PolarData:
    """把一个极化 dat 解码成待写数组（不碰 H5）。

    下载阶段不做 rank 筛选：每个 swath 的全部主 echo chunk（碎片、chunk 0 除外）
    都取；完整 chunk 汇总以 JSON 字符串随景写入，供以后有可靠标准时筛选。
    noise chunk 有就存、没有就跳过（S1A 大部分景没有）。
    """
    l0 = l0rules.L0Scene(dat_path, satellite)
    bursts = {num: l0.all_burst_ids(num) for num in SWATH_NUMBERS.values()}
    noises = l0.noise_chunks_by_swath()
    scene_attrs = {"chunks_summary": json.dumps(
        l0.chunks_summary(), ensure_ascii=False, sort_keys=True)}
    logger.info("%s %s：bursts=%s noises=%s", scene.name, polar,
                {f"swath{n}": len(ids) for n, ids in bursts.items()},
                {f"swath{n}": len(ids) for n, ids in noises.items()})

    rank: dict[str, dict[str, np.ndarray]] = {}
    noise: dict[str, dict[str, np.ndarray]] = {}
    for swath in SWATHS:
        num = SWATH_NUMBERS[swath]
        rank[swath] = {f"b{cid}_rank": l0.rank_rows(cid) for cid in bursts[num]}
        noise[swath] = {f"b{cid}_noise": l0.noise_block(cid) for cid in noises.get(num, [])}
    return _PolarData(rank=rank, noise=noise, scene_attrs=scene_attrs)


def _write_scene_payload(payload: _ScenePayload, cfg: RunConfig, store: H5Store,
                         hb: Heartbeat, skipped: set[str]) -> tuple[str, str]:
    """把一个景的解码结果写入 H5，返回 ``(status, detail)``。"""
    if payload.no_dat == len(POLARIZATIONS):
        _append_skipped(cfg.skipped_file, payload.scene.name, skipped)
        logsetup.ui("⚠ %s：ZIP 内无 0SDV 测量 dat，永久跳过", payload.scene.name)
        return "skipped", "无 measurement dat"

    written = 0
    for polar, pdata in payload.polar.items():
        try:
            written += _write_polar(payload.scene, pdata, polar, cfg, store, hb)
        except Exception as exc:                      # 单极化失败：继续下一极化
            payload.errors.append(f"{polar}: {type(exc).__name__}: {exc}")
            logger.exception("%s 写入 %s 失败", payload.scene.name, polar)

    if payload.errors:
        return "failed", "；".join(payload.errors)
    logsetup.ui("✓ %s 完成：%d 个 H5 分片", payload.scene.name, written)
    return "ok", ""


def _write_polar(scene: catalog.Scene, pdata: _PolarData, polar: str,
                 cfg: RunConfig, store: H5Store, hb: Heartbeat) -> int:
    """把一个极化的 rank/noise 写入 6 个 H5（3 swath × rank/noise），返回分片数。"""
    data_type = f"{cfg.satellite}-iw-raw-s-{polar}"
    written = 0
    for swath in SWATHS:
        store.write_scene(cfg.h5_path(polar, swath, "rank"), scene.name, data_type, swath,
                          pdata.rank[swath], scene_attrs=pdata.scene_attrs)
        written += 1
        hb.tick()

        noise_ds = pdata.noise.get(swath, {})
        if noise_ds:
            store.write_scene(cfg.h5_path(polar, swath, "noise"), scene.name, data_type, swath,
                              noise_ds, scene_attrs=pdata.scene_attrs)
            written += 1
        hb.tick()
    return written


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------
def _batched(items: list, size: int):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _sleep(seconds: float) -> None:
    """可被 Ctrl-C 及时打断的粗粒度等待（1s 一档）。"""
    end = time.monotonic() + max(0.0, seconds)
    while True:
        remain = end - time.monotonic()
        if remain <= 0:
            return
        time.sleep(min(1.0, remain))


def _remove(path: str | None) -> None:
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except OSError as exc:
            logger.warning("删除失败 %s：%s", path, exc)


def _keep_or_drop_zip(zip_path: str, cfg: RunConfig) -> None:
    """默认删除整包；只有显式配置 ``keep_zip_dir`` 时才移动到留档目录。"""
    if cfg.keep_zip_dir:
        target = os.path.join(cfg.keep_zip_dir, os.path.basename(zip_path))
        try:
            shutil.move(zip_path, target)
            logger.info("整包留档：%s", target)
        except OSError as exc:
            logger.error("整包留档失败（%s），保留在临时目录 %s", exc, zip_path)
        return
    _remove(zip_path)


def _clean_temp_dirs(cfg: RunConfig) -> None:
    """每次运行前清掉上次残留的中间文件（H5 主文件不受影响）。"""
    for path in (cfg.zip_dir, cfg.dat_dir, cfg.h5temp_dir):
        if os.path.isdir(path):
            shutil.rmtree(path, ignore_errors=True)
        os.makedirs(path, exist_ok=True)


def _read_skipped(path: str) -> set[str]:
    if not os.path.exists(path):
        return set()
    with open(path, "r", encoding="utf-8") as f:
        return {line.strip() for line in f if line.strip()}


def _append_skipped(path: str, scene: str, cache: set[str]) -> None:
    if scene in cache:
        return
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"{scene}\n")
    cache.add(scene)