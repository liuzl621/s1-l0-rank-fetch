"""父进程守护（**默认入口**）：拉起 pipeline 子进程，按心跳判活，停滞则杀掉重启。

职责边界
--------
· 只做监视与进程管理：不 import ``pipeline``，只读 ``heartbeat.json`` 与子进程状态；
· 子进程 stdout/stderr **直接继承终端**（不做 PIPE 捕获）：pipeline 自己的 console
  handler 已经是「WARNING + 里程碑」，monitor 只额外插入 ``[monitor]`` 前缀的行；
  这样没有管道缓冲反压问题，两进程写同一终端也不会互相阻塞；
· 子进程与 monitor 同会话、同进程组（**绝不做 setsid/nohup 分离**）：
  monitor 被 Ctrl-C / kill / 机器重启时，子进程一并消失；
· 退出码 ``0``（全成功）/ ``3``（有失败景）都算正常结束，不再重启；
  只有被信号杀死、其它退出码（含 Python 未捕获异常的 ``1``）、或心跳停滞才重启。

判活口径
--------
``heartbeat.json`` 的 mtime 就是"业务还在推进"的证明。pipeline 侧的 watchdog 在
阶段停滞时会**故意停止刷新**该文件，所以 monitor 只需要看 mtime 年龄。
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time

from . import logsetup
from .config import EXIT_INTERRUPTED, EXIT_OK, EXIT_PARTIAL, EXIT_UNSTABLE, RunConfig

logger = logging.getLogger(__name__)


class Monitor:
    """守护子进程：停滞 → 杀掉重启；正常退出 → 收工。

    所有与时间/进程相关的动作都可注入（``spawn`` / ``now`` / ``sleep``），
    便于单测在不联网、不等待的情况下验证状态机。
    """

    def __init__(self, cmd: list[str], heartbeat_file: str,
                 stall_timeout: float = 600.0, max_restarts: int = 5,
                 restart_backoff: float = 30.0, kill_grace: float = 5.0,
                 log: logging.Logger | None = None, spawn=None,
                 now=time.time, sleep=time.sleep) -> None:
        self._cmd = list(cmd)
        self._heartbeat = heartbeat_file
        self._stall = float(stall_timeout)
        self._max_restarts = int(max_restarts)
        self._backoff = float(restart_backoff)
        self._grace = float(kill_grace)
        self._log = log or logger
        self._spawn = spawn or _popen
        self._now = now
        self._sleep = sleep
        self._stop = False
        self._child = None

    # ── 信号：monitor 退出的同时必须带走子进程 ───────────────────────
    def install_signal_handlers(self) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, self._on_signal)
            except ValueError:                       # 非主线程（测试）忽略
                pass

    def _on_signal(self, signum, frame) -> None:
        if self._stop:                               # 第二次 Ctrl-C 直接退出
            raise KeyboardInterrupt
        self._stop = True
        child = self._child
        if child is not None and child.poll() is None:
            try:
                child.terminate()
            except OSError:
                pass

    # ── 主循环 ───────────────────────────────────────────────────────
    def run(self) -> int:
        restarts = 0
        while True:
            started = self._now()
            child = self._spawn(self._cmd)
            self._child = child
            self._log.info("已拉起 pipeline 子进程 pid=%s（第 %d 次）",
                           getattr(child, "pid", "?"), restarts + 1)

            stalled = self._supervise(child, started)
            code = child.poll()
            if code is None:
                code = child.wait()
            self._child = None

            if self._stop:
                self._log.info("收到退出信号，子进程已终止")
                return EXIT_INTERRUPTED
            if not stalled and code in (EXIT_OK, EXIT_PARTIAL):
                self._log.info("pipeline 正常结束（rc=%d）", code)
                return code

            restarts += 1
            if restarts > self._max_restarts:
                self._log.error("子进程已重启 %d 次仍不稳定，放弃（已入库的景不会丢）",
                                self._max_restarts)
                return EXIT_UNSTABLE
            delay = self._backoff * restarts
            self._log.warning("子进程异常结束（rc=%s，停滞=%s），%.0fs 后第 %d/%d 次重启",
                              code, stalled, delay, restarts, self._max_restarts)
            self._sleep(delay)

    def _supervise(self, child, started: float) -> bool:
        """守着子进程直到它结束或超时；返回 True 表示因停滞被杀。"""
        while True:
            if self._stop:
                return False
            if child.poll() is not None:
                return False
            age = self._beat_age(started)
            if age > self._stall:
                self._log.warning("心跳停滞 %.0fs（阈值 %.0fs，阶段见 heartbeat.json），"
                                  "杀掉子进程并重启", age, self._stall)
                _kill(child, self._grace, self._sleep)
                return True
            self._sleep(1.0)

    def _beat_age(self, started: float) -> float:
        """心跳"停了多少秒"。

        上一轮运行遗留的 ``heartbeat.json`` （同一起始日期重跑时必然存在）不能被算作
        本轮的心跳，否则新子进程一启动就会被误判成停滞。所以基准取
        ``max(mtime, started)``。
        """
        try:
            mtime = os.path.getmtime(self._heartbeat)
        except OSError:                              # 子进程还没写出第一份心跳
            return self._now() - started
        return self._now() - max(mtime, started)


# ---------------------------------------------------------------------------
# 子进程与终止
# ---------------------------------------------------------------------------
def _popen(cmd: list[str]) -> subprocess.Popen:
    """与 monitor 同会话/同进程组地拉起子进程，stdio 全部继承。

    ``stdin=DEVNULL``：让鉴权在缺凭据时**立刻报错**而不是卡在交互输入上。
    """
    return subprocess.Popen(cmd, stdin=subprocess.DEVNULL)


def _kill(child, grace: float, sleep=time.sleep) -> None:
    try:
        child.terminate()
    except OSError:
        return
    waited = 0.0
    while waited < grace and child.poll() is None:
        sleep(1.0)
        waited += 1.0
    if child.poll() is None:
        try:
            child.kill()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# 入口（由 cli 调用）
# ---------------------------------------------------------------------------
def main(cfg: RunConfig, extra_argv: list[str]) -> int:
    """配置 monitor 日志并守护子进程；``extra_argv`` 原样透传给 ``run``。"""
    log = logsetup.setup_monitor_logging(cfg)

    cmd = [sys.executable, "-m", "s1l0fetch", "run"]
    if "--run-tag" not in extra_argv:
        cmd += ["--run-tag", cfg.run_tag]            # 与业务日志同 tag，便于配对
    cmd += list(extra_argv)

    log.info("monitor 启动（日志：%s）", cfg.monitor_log_file)
    log.info("判活：心跳文件 %s，停滞 %.0fs 即杀掉重启，最多重启 %d 次",
             cfg.heartbeat_file, cfg.monitor_stall_timeout, cfg.max_restarts)
    log.info("子进程：%s", " ".join(cmd))

    # 清掉上一轮遗留的心跳：新子进程会自己写第一份（_beat_age 也做了兜底）
    try:
        os.remove(cfg.heartbeat_file)
    except OSError:
        pass

    monitor = Monitor(cmd, cfg.heartbeat_file, cfg.monitor_stall_timeout, cfg.max_restarts)
    monitor.install_signal_handlers()
    return monitor.run()

# # 启用管线的指令
# PYTHONPATH=src python -m s1l0fetch --start 2026-01-01 --days 12
