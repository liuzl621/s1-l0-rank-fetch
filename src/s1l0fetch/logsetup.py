"""日志双通道：业务日志全量落文件，终端只留关键信息。

为什么分两层
------------
· 每景/每极化/每 swath 的细节只对事后排查有用 → 全量写文件（``logs/fetch_<时间>_<sat>.log``）；
· 终端是跑的时候给人看的，几千行会把关键信息淹掉 → 只保留 WARNING 及以上，
  外加少量**显式挑选**的里程碑（启动摘要、每天进度、每景完成、心跳、失败、收尾）。

里程碑用 ``ui()``：一条消息同时写文件（带时间戳，便于复盘）和终端（不受
``term_level`` 过滤）。所以"终端显示什么"由代码显式决定，而不是靠日志级别去猜。

monitor 进程另用 ``setup_monitor_logging``：自己的事件写 ``monitor_<时间>_<sat>.log``，
终端行带 ``[monitor]`` 前缀，与子进程输出的业务里程碑区分开。
"""

from __future__ import annotations

import faulthandler
import logging
import os
import sys

from .config import RunConfig

UI_LOGGER = "s1l0fetch.ui"

_STATE: dict = {"pipeline_log": None, "monitor_log": None, "faulthandler": None}

_VERBOSE_FMT = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
_SHORT_FMT = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
_UI_FMT = logging.Formatter("%(asctime)s %(message)s", datefmt="%H:%M:%S")
_MONITOR_FMT = logging.Formatter("[monitor] %(asctime)s %(message)s", datefmt="%H:%M:%S")


def _clear(logger: logging.Logger) -> None:
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:                      # 已关闭的 handler 不阻塞后续配置
            pass


def _file_handler(path: str, level: str) -> logging.Handler:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setLevel(getattr(logging, level.upper()))
    handler.setFormatter(_VERBOSE_FMT)
    return handler


def _stream_handler(level: int, formatter: logging.Formatter,
                    stream=None) -> logging.Handler:
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setLevel(level)
    handler.setFormatter(formatter)
    return handler


def _enable_faulthandler(log_path: str) -> None:
    """段错误/死锁等硬崩溃也留一份栈到日志（进程内 watchdog 抓不到这些）。"""
    old = _STATE.get("faulthandler")
    if old is not None:                        # 重复配置时释放旧句柄
        faulthandler.disable()
        try:
            old.close()
        except Exception:
            pass
        _STATE["faulthandler"] = None
    try:
        handle = open(log_path, "a", encoding="utf-8")
    except OSError:
        return
    faulthandler.enable(file=handle, all_threads=True)
    _STATE["faulthandler"] = handle            # 持有引用，避免句柄被回收


def setup_pipeline_logging(cfg: RunConfig, stream=None) -> str:
    """配置业务进程日志，返回日志文件路径。

    Args:
        stream: 终端输出流（测试可注入）。默认 ``sys.stdout``。
    """
    path = cfg.log_file
    root = logging.getLogger()
    _clear(root)
    root.setLevel(logging.DEBUG)               # 由各 handler 自己控制可见级别
    root.addHandler(_file_handler(path, cfg.log_level))
    root.addHandler(_stream_handler(getattr(logging, cfg.term_level.upper()), _SHORT_FMT, stream))

    ui_logger = logging.getLogger(UI_LOGGER)
    _clear(ui_logger)
    ui_logger.propagate = False                # 只走终端，避免与 root 重复写文件
    ui_logger.setLevel(logging.INFO)
    ui_logger.addHandler(_stream_handler(logging.INFO, _UI_FMT, stream))

    _enable_faulthandler(path)
    _STATE["pipeline_log"] = path
    return path


def setup_monitor_logging(cfg: RunConfig, stream=None) -> logging.Logger:
    """配置 monitor 进程日志：自己一个文件 + 终端（``[monitor]`` 前缀），返回其 logger。"""
    path = cfg.monitor_log_file
    root = logging.getLogger()
    _clear(root)
    root.setLevel(logging.DEBUG)
    root.addHandler(_file_handler(path, cfg.log_level))     # monitor 侧无终端 handler

    logger = logging.getLogger("s1l0fetch.monitor")
    _clear(logger)
    logger.propagate = False
    logger.setLevel(logging.INFO)
    logger.addHandler(_file_handler(path, cfg.log_level))
    logger.addHandler(_stream_handler(logging.INFO, _MONITOR_FMT, stream))

    _enable_faulthandler(path)
    _STATE["monitor_log"] = path
    return logger


def is_configured() -> bool:
    return _STATE["pipeline_log"] is not None


def current_log_path() -> str:
    return _STATE["pipeline_log"] or "(日志未初始化)"


def ui(message: str, *args) -> None:
    """里程碑：一条消息同时进文件（INFO）与终端（忽略 ``term_level``）。

    多行消息逐行输出，保证每一行都带时间戳（启动摘要是多行）。
    """
    text = message % args if args else message
    root = logging.getLogger()
    ui_logger = logging.getLogger(UI_LOGGER)
    for line in text.splitlines() or [""]:
        root.info(line)
        ui_logger.info(line)