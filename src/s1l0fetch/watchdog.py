"""心跳：把"还在推进"落成可观察的信号。

两层配合（各有各的边界）
------------------------
· 进程内 ``Heartbeat``：业务在阶段边界/每块数据上打点，后台线程按 ``interval``
  覆写 ``heartbeat.json``。一旦 ``idle_seconds`` 超过 ``stall_timeout``，它**停止刷新**
  文件 mtime 并报一次停滞告警——主流程下一次打点处就能看到"该放弃了"。
· 进程外 ``monitor``：只看这个文件的 mtime，超时就杀掉重启。这样连
  "卡在解码内部、主线程自己都没机会检查"的情况也能兜住。

刻意保留的局限：进程被 SIGKILL / OOM / 掉电时，进程内什么都做不了，只能靠 monitor。

``pause()`` 是给"合理的静默"用的（重试退避、熔断冷却、补跑等待）：这期间心跳照常
刷新，不会被误判成卡死。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time

from . import logsetup

logger = logging.getLogger(__name__)

ETA_MIN_SAMPLES = 3     # 少于这么多个景完成前，平均耗时不可信，不给 ETA


def format_duration(seconds: float) -> str:
    """人类可读时长：``42s`` / ``12m30s`` / ``1h52m``。"""
    total = int(max(0.0, seconds))
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}m"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def estimate_eta(elapsed: float, done: int, planned: int,
                 min_samples: int = ETA_MIN_SAMPLES) -> float | None:
    """按「本阶段已用时间 / 已完成数」线性外推剩余时间；样本不足时返回 None。

    只估算**当前阶段**（当天/当轮），不跨天外推：后面的日期还没检索，景数未知。
    """
    remaining = planned - done
    if remaining <= 0:
        return 0.0
    if done < min_samples:
        return None
    return elapsed / done * remaining


class Heartbeat:
    """进程内心跳：业务打点 + 后台线程落盘（停滞时不再落盘）。"""

    def __init__(self, path: str, interval: float = 60.0,
                 ui_interval: float = 300.0, stall_timeout: float = 420.0) -> None:
        self.path = path
        self._interval = float(interval)
        self._ui_interval = max(float(ui_interval), self._interval)
        self._stall = float(stall_timeout)

        self._lock = threading.Lock()
        self._stage = "init"
        self._scene = ""
        self._phase = "启动"
        self._done = 0
        self._total = 0
        self._phase_started = time.monotonic()
        self._bytes = 0
        self._last_tick = time.monotonic()
        # 前台阶段（解码/写 H5）：激活后停滞判定只看前台进度，
        # 后台下载线程的 tick_bg 不能掩盖前台卡死。
        self._fg_stage = ""
        self._fg_scene = ""
        self._last_fg_tick = time.monotonic()
        self._paused_until = 0.0
        self._pause_reason = ""
        self._warned_at: tuple[str, str] | None = None
        self._last_ui = 0.0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ── 业务打点 ─────────────────────────────────────────────────────
    def enter(self, stage: str, scene: str = "", total: int | None = None) -> None:
        """进入一个阶段（也用作"心跳一下"）：``catalog`` / ``download`` / ..."""
        with self._lock:
            self._stage = stage
            self._scene = scene
            if total is not None:
                self._total = total
            self._last_tick = time.monotonic()

    def tick(self, nbytes: int = 0) -> None:
        """前台进度（解码/写 H5）；有前台阶段时同时刷新前台时间戳。"""
        with self._lock:
            now = time.monotonic()
            self._last_tick = now
            self._bytes += int(nbytes)
            if self._fg_stage:
                self._last_fg_tick = now

    def tick_bg(self, nbytes: int = 0) -> None:
        """后台进度（下载）：只累计字节，不刷新前台停滞判定。"""
        with self._lock:
            self._last_tick = time.monotonic()
            self._bytes += int(nbytes)

    def foreground(self, stage: str, scene: str = "") -> None:
        """进入前台阶段：此后的停滞只认 ``tick``，不认 ``tick_bg``。"""
        with self._lock:
            now = time.monotonic()
            self._fg_stage = stage
            self._fg_scene = scene
            self._stage = stage
            self._scene = scene
            self._last_fg_tick = now
            self._last_tick = now

    def end_foreground(self) -> None:
        """退出前台阶段：回到“任意进度（含后台下载）都算活着”。"""
        with self._lock:
            self._fg_stage = ""
            self._fg_scene = ""
            self._last_tick = time.monotonic()

    def advance(self) -> None:
        """一个景结束（不管成败）——ETA 看的是实际耗时，失败的景也占时间。"""
        with self._lock:
            now = time.monotonic()
            self._done += 1
            self._last_tick = now
            self._last_fg_tick = now

    def begin_phase(self, label: str, planned: int) -> None:
        """切到一个新的进度阶段（某一天 / 某一轮补跑），重置计数与计时。"""
        with self._lock:
            now = time.monotonic()
            self._phase = label
            self._done = 0
            self._total = int(planned)
            self._phase_started = now
            self._last_tick = now
            self._last_fg_tick = now
            self._fg_stage = ""
            self._fg_scene = ""

    def pause(self, seconds: float, reason: str = "") -> None:
        """声明一段合理的静默（退避/冷却/补跑等待）：这期间照常刷新，不算卡死。

        前台阶段（解码/写 H5）激活时忽略：后台下载的退避不能掩盖前台卡死。
        """
        with self._lock:
            if self._fg_stage:
                return
            until = time.monotonic() + max(0.0, float(seconds))
            self._paused_until = max(self._paused_until, until)
            self._pause_reason = reason
        logger.info("心跳暂停 %.0fs（%s）", seconds, reason or "静默等待")

    def resume(self) -> None:
        with self._lock:
            now = time.monotonic()
            self._paused_until = 0.0
            self._pause_reason = ""
            self._last_tick = now
            self._last_fg_tick = now

    # ── 观测 ─────────────────────────────────────────────────────────
    @property
    def idle_seconds(self) -> float:
        """停滞时长：有前台阶段时只看前台，否则看任意进度（含下载）。"""
        with self._lock:
            return time.monotonic() - (self._last_fg_tick if self._fg_stage else self._last_tick)

    def snapshot(self) -> dict:
        with self._lock:
            now = time.monotonic()
            paused = now < self._paused_until
            elapsed = now - self._phase_started
            eta = estimate_eta(elapsed, self._done, self._total)
            idle = now - (self._last_fg_tick if self._fg_stage else self._last_tick)
            return {
                "ts": time.time(),
                "pid": os.getpid(),
                "phase": self._phase,
                "stage": self._fg_stage or self._stage,
                "scene": self._fg_scene or self._scene,
                "fg_stage": self._fg_stage,
                "done": self._done,
                "total": self._total,
                "elapsed": round(elapsed, 1),
                "eta_seconds": None if eta is None else round(eta, 1),
                "bytes": self._bytes,
                "idle_seconds": round(idle, 1),
                "paused": paused,
                "pause_reason": self._pause_reason if paused else "",
            }

    # ── 生命周期 ─────────────────────────────────────────────────────
    def start(self) -> "Heartbeat":
        self._write()
        self._thread = threading.Thread(target=self._loop, name="heartbeat", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(2.0, self._interval * 2))
            self._thread = None

    # ── 内部 ─────────────────────────────────────────────────────────
    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            self._beat()

    def _beat(self) -> None:
        snap = self.snapshot()
        stalled = snap["idle_seconds"] > self._stall and not snap["paused"]
        if stalled:
            key = (snap["stage"], snap["scene"])
            if self._warned_at != key:       # 每段停滞只报一次，避免刷屏
                self._warned_at = key
                logger.warning("阶段 %s（%s）已 %.0fs 无进展，超过 %.0fs：停止刷新心跳，"
                               "交由 monitor 判死重启", snap["stage"], snap["scene"] or "-",
                               snap["idle_seconds"], self._stall)
            return                           # 关键：不刷新 mtime，monitor 才能发现

        self._warned_at = None
        self._write(snap)
        now = time.monotonic()
        if now - self._last_ui >= self._ui_interval:
            self._last_ui = now
            eta = ("ETA 估算中（完成 3 景后给出）" if snap["eta_seconds"] is None
                   else f"ETA {format_duration(snap['eta_seconds'])}")
            logsetup.ui("⏱ %s | %d/%d 景 | 已用 %s | %s | 已收 %.1f GB | %s %.0fs 前%s",
                        snap["phase"], snap["done"], snap["total"],
                        format_duration(snap["elapsed"]), eta,
                        snap["bytes"] / 2 ** 30, snap["stage"], snap["idle_seconds"],
                        f"（{snap['pause_reason']}）" if snap["paused"] else "")

    def _write(self, snap: dict | None = None) -> None:
        snap = snap or self.snapshot()
        tmp = f"{self.path}.tmp"
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(snap, fh, ensure_ascii=False)
            os.replace(tmp, self.path)
        except OSError as exc:               # 心跳写不了也不该拖垮下载
            logger.debug("心跳写入失败：%s", exc)


# ---------------------------------------------------------------------------
# 并发启动保护
# ---------------------------------------------------------------------------
def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def ensure_single_instance(path: str) -> None:
    """同一个运行目录已有存活进程时拒绝启动，避免两个进程写同一批 H5。"""
    if not os.path.exists(path):
        return
    try:
        with open(path, "r", encoding="utf-8") as fh:
            pid = int(json.load(fh).get("pid") or 0)
    except (OSError, ValueError):
        return
    if pid and pid != os.getpid() and _alive(pid):
        raise RuntimeError(
            f"同一运行目录已有存活进程 pid={pid}（心跳文件 {path}）；"
            f"确认它已退出后删除该文件再试")