"""第 2 段：整包 ZIP 下载。

设计约束
--------
· 只做一件事：把一个景的 ZIP 完整落到本地，并校验总字节数。
· ASF datapool **只接受 GET**（HEAD 返回 403），所以大小一律用 GET + stream 取
  ``Content-Length``——不要把 HEAD 的非 200 当成鉴权失败。
· 分块并发写盘用 ``os.pwrite``（定位写，线程安全）：先 truncate 预分配，再用
  Range 请求并行填充，完成后校验“实际写入 == 期望大小”。
· 两道闸门：连续 ``STALL_SECONDS`` 无新字节 / 超过单文件时限 → 中止并删除半成品。
"""

from __future__ import annotations

import logging
import os
import shutil
import threading
import time
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait

import requests

logger = logging.getLogger(__name__)

CONNECT_TIMEOUT = 20
READ_TIMEOUT = 120
CHUNK_BYTES = 50 * 1024 * 1024       # 单个 Range 请求覆盖的字节数
IO_BLOCK = 1024 * 1024               # 单次写入磁盘的字节数
STALL_SECONDS = 180                  # 连续多久没有新字节即中止
MIN_RATE_BPS = 0.3 * 1024 * 1024     # 单文件最低可接受速率，用于估算总时限
DEADLINE_FLOOR = 300                 # 单文件时限下限（秒）
DISK_HEADROOM = 1.2                  # 磁盘余量 = 载荷大小 × 该倍数


class DownloadError(Exception):
    """下载失败基类。``retryable`` 决定 pipeline 是否重试。"""
    retryable = False


class NetworkFailure(DownloadError):
    """网络类失败：超时、断连、5xx/429、分块字节不足。"""
    retryable = True


class DeadlineExceeded(DownloadError):
    """停滞闸门或单文件时限触发。"""
    retryable = True


class LocalFailure(DownloadError):
    """本地环境问题：磁盘不足、写盘失败。不重试，需要人工处理。"""


class FatalFailure(DownloadError):
    """不可恢复：404、服务器不支持 Range。"""


class _Progress:
    """线程安全的重写进度计数器（只用于判活与最终校验）。"""

    def __init__(self, total: int) -> None:
        self.total = total
        self._written = 0
        self._last_activity = time.monotonic()
        self._lock = threading.Lock()

    def add(self, n: int) -> None:
        with self._lock:
            self._written += n
            self._last_activity = time.monotonic()

    @property
    def written(self) -> int:
        with self._lock:
            return self._written

    def idle_seconds(self) -> float:
        with self._lock:
            return time.monotonic() - self._last_activity


def _resolve(url: str, cookies: dict) -> str:
    """跟随重定向拿到真正的下载地址（同时验证鉴权仍然有效）。"""
    session = requests.Session()
    session.cookies.update(cookies)
    try:
        with session.get(url, stream=True, allow_redirects=True,
                         timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as resp:
            if resp.status_code in (401, 403):
                raise NetworkFailure(f"鉴权失效或无权限 (HTTP {resp.status_code})")
            if resp.status_code == 404:
                raise FatalFailure("远端 ZIP 不存在 (HTTP 404)")
            resp.raise_for_status()
            return resp.url
    except DownloadError:
        raise
    except Exception as exc:
        raise NetworkFailure(f"解析下载地址失败: {type(exc).__name__}: {exc}") from exc
    finally:
        session.close()


def _content_length(url: str, cookies: dict) -> int:
    """用 GET（stream，不读 body）取总字节数。"""
    session = requests.Session()
    session.cookies.update(cookies)
    try:
        with session.get(url, stream=True, allow_redirects=True,
                         timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as resp:
            if resp.status_code in (401, 403):
                raise NetworkFailure(f"鉴权失效或无权限 (HTTP {resp.status_code})")
            if resp.status_code == 404:
                raise FatalFailure("远端 ZIP 不存在 (HTTP 404)")
            resp.raise_for_status()
            total = resp.headers.get("Content-Length")
            if not total:
                raise NetworkFailure("远端未返回 Content-Length")
            return int(total)
    except DownloadError:
        raise
    except Exception as exc:
        raise NetworkFailure(f"读取远端大小失败: {type(exc).__name__}: {exc}") from exc
    finally:
        session.close()


def _check_disk(out_path: str, size: int) -> None:
    free = shutil.disk_usage(os.path.dirname(os.path.abspath(out_path))).free
    if free < size * DISK_HEADROOM:
        raise LocalFailure(f"磁盘空间不足：需要约 {size * DISK_HEADROOM / 2**30:.1f}GB，"
                           f"当前可用 {free / 2**30:.1f}GB")


def _fetch_range(url: str, cookies: dict, start: int, end: int,
                 fd: int, progress: _Progress, stop: threading.Event,
                 on_bytes=None) -> None:
    """下载一个字节区间并定位写入 fd。"""
    session = requests.Session()
    session.cookies.update(cookies)
    try:
        with session.get(url, headers={"Range": f"bytes={start}-{end}"}, stream=True,
                         allow_redirects=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as resp:
            if resp.status_code == 200:
                raise FatalFailure("服务器忽略了 Range 请求（返回 200 全量），无法分块下载")
            if resp.status_code != 206:
                raise NetworkFailure(f"分块请求失败 (HTTP {resp.status_code})")

            offset = start
            for block in resp.iter_content(IO_BLOCK):
                if stop.is_set():
                    return
                if not block:
                    continue
                os.pwrite(fd, block, offset)
                offset += len(block)
                progress.add(len(block))
                if on_bytes is not None:      # 心跳打点（线程安全由调用方保证）
                    on_bytes(len(block))
            if offset != end + 1:
                raise NetworkFailure(f"分块字节不足: {offset - start}/{end - start + 1}")
    except DownloadError:
        raise
    except Exception as exc:
        raise NetworkFailure(f"分块下载异常: {type(exc).__name__}: {exc}") from exc
    finally:
        session.close()


def download_zip(url: str, out_path: str, cookies: dict, threads: int,
                 on_bytes=None) -> str:
    """整包下载到 ``out_path``；失败时删除半成品并抛 ``DownloadError``。

    Args:
        on_bytes: 可选回调，每落盘一块调用一次（传本次新增字节数），用于心跳打点。
    """
    actual_url = _resolve(url, cookies)
    size = _content_length(actual_url, cookies)
    _check_disk(out_path, size)
    logger.info("%s 整包 %s：%.2f GB，%d 线程分块下载",
                os.path.basename(url), os.path.basename(out_path), size / 2 ** 30, threads)

    if os.path.exists(out_path):
        os.remove(out_path)
    with open(out_path, "wb") as fh:
        fh.truncate(size)

    progress = _Progress(size)
    stop = threading.Event()
    deadline = time.monotonic() + max(DEADLINE_FLOOR, 1.5 * size / MIN_RATE_BPS)
    ranges = [(start, min(start + CHUNK_BYTES - 1, size - 1))
              for start in range(0, size, CHUNK_BYTES)]

    fd = os.open(out_path, os.O_WRONLY)
    started = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=threads) as pool:
            futures = [pool.submit(_fetch_range, actual_url, cookies, s, e, fd, progress, stop,
                                   on_bytes)
                       for s, e in ranges]
            pending = set(futures)
            while pending:
                done, pending = wait(pending, timeout=1.0, return_when=FIRST_EXCEPTION)
                for fut in done:
                    exc = fut.exception()
                    if exc is not None:
                        stop.set()
                        raise exc
                if pending and progress.idle_seconds() > STALL_SECONDS:
                    stop.set()
                    raise DeadlineExceeded(
                        f"连续 {STALL_SECONDS}s 无新字节（已写 {progress.written}/{size}）")
                if pending and time.monotonic() > deadline:
                    stop.set()
                    raise DeadlineExceeded(
                        f"超出单文件时限（已写 {progress.written}/{size}）")
    except BaseException:
        os.close(fd)
        if os.path.exists(out_path):
            os.remove(out_path)
        raise
    else:
        os.close(fd)

    written = os.path.getsize(out_path)
    if written != size or progress.written != size:
        os.remove(out_path)
        raise NetworkFailure(f"写入字节不完整: 文件 {written} / 进度 {progress.written} / 期望 {size}")

    logger.info("%s 下载完成：%.2f GB，用时 %.0fs",
                os.path.basename(out_path), size / 2 ** 30, time.monotonic() - started)
    return out_path