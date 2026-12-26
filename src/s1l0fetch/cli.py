"""命令行入口：默认 ``monitor``（守护），``run`` 是它拉起的业务子进程。

    python -m s1l0fetch --start 2025-10-01 --days 12     # 默认：monitor 守护 + 业务日志
    python -m s1l0fetch run --start ...                  # 仅业务进程（调试/前台直跑用）

本模块只做参数解析、日志初始化与模式分发；下载逻辑全在 ``pipeline.run``。
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime

from . import logsetup
from .config import (EXIT_OK, EXIT_PARTIAL, DEFAULT_THREADS, DEFAULT_WINDOW, LOG_LEVELS,
                     SUPPORTED_SATELLITES, RunConfig)
from .pipeline import run


def _parse_date(text: str) -> date:
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"日期格式应为 YYYY-MM-DD，收到 {text!r}") from exc


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"需要整数，收到 {text!r}") from exc
    if value < 1:
        raise argparse.ArgumentTypeError(f"需要 >= 1，收到 {value}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="s1l0fetch",
        description="Sentinel-1A/1C/1D Level-0 整包下载 → 解压 → rank/noise H5（纯下载链路）",
        epilog="子命令：monitor（默认，守护 pipeline）/ run（只跑业务进程）",
    )
    parser.add_argument("--satellite", default="s1c", choices=list(SUPPORTED_SATELLITES),
                        help="卫星来源（默认 s1c）")
    parser.add_argument("--start", type=_parse_date, default=date.today(),
                        help="起始日期 YYYY-MM-DD（默认今天）")
    parser.add_argument("--days", type=_positive_int, default=1, help="连续处理天数（默认 1）")
    parser.add_argument("--h5-base", default=None,
                        help="H5 输出基目录（默认按卫星分桶：<H5_ROOT>/rank_and_noise_h5_<sat>）")
    parser.add_argument("--temp-root", default=None,
                        help="临时工作区根目录（默认 config.DEFAULT_TEMP_ROOT）")
    parser.add_argument("--window", type=_positive_int, default=DEFAULT_WINDOW,
                        help=f"同时下载的景数（默认 {DEFAULT_WINDOW}）")
    parser.add_argument("--threads", type=_positive_int, default=DEFAULT_THREADS,
                        help=f"单 ZIP 分块下载线程数（默认 {DEFAULT_THREADS}）")
    parser.add_argument("--max-attempts", type=_positive_int, default=3,
                        help="单景最大尝试次数（默认 3）")
    parser.add_argument("--retry-backoff", type=float, default=60.0,
                        help="重试间隔秒数，按尝试次数线性放大（默认 60）")
    parser.add_argument("--retry-rounds", type=int, default=2,
                        help="末轮补跑轮数（默认 2；0 = 不补跑，失败留给下次运行）")
    parser.add_argument("--retry-round-interval", type=float, default=300.0,
                        help="首轮补跑前的等待秒数，之后翻倍（默认 300）")
    parser.add_argument("--breaker-threshold", type=int, default=5,
                        help="连续多少个景网络失败触发熔断冷却（默认 5）")
    parser.add_argument("--breaker-cooldown", type=float, default=300.0,
                        help="首次冷却秒数，之后翻倍（默认 300）")
    parser.add_argument("--keep-zip-dir", default=None, metavar="DIR",
                        help="可选：显式给出绝对路径才把完整 ZIP 留档（默认关闭，处理完即删）")
    parser.add_argument("--limit", type=int, default=None,
                        help="可选：每天只处理前 N 景（试跑用）")

    log_group = parser.add_argument_group("日志")
    log_group.add_argument("--log-dir", default=None, help="日志目录（默认 config.DEFAULT_LOG_DIR）")
    log_group.add_argument("--log-level", default="INFO", choices=list(LOG_LEVELS),
                           help="文件日志级别（默认 INFO，写全量业务日志）")
    log_group.add_argument("--term-level", default="WARNING", choices=list(LOG_LEVELS),
                           help="终端日志级别（默认 WARNING；里程碑行不受此限制）")
    log_group.add_argument("--run-tag", default=None,
                           help="本次运行的时间标识（monitor 自动生成并透传给子进程）")

    beat_group = parser.add_argument_group("心跳 / 守护")
    beat_group.add_argument("--heartbeat", type=float, default=60.0,
                            help="心跳文件刷新间隔秒数（默认 60）")
    beat_group.add_argument("--ui-heartbeat", type=float, default=300.0,
                            help="终端心跳行间隔秒数（默认 300）")
    beat_group.add_argument("--stall-timeout", type=float, default=420.0,
                            help="停滞阈值秒数：超过即告警并停止刷新心跳，由 monitor 重启（默认 420）")
    beat_group.add_argument("--monitor-stall-timeout", type=float, default=600.0,
                            help="monitor 判死阈值秒数，超过即杀掉重启（默认 600）")
    beat_group.add_argument("--max-restarts", type=int, default=5,
                            help="monitor 最多重启子进程次数（默认 5）")
    return parser


def _build_config(args: argparse.Namespace) -> RunConfig:
    overrides = {}
    if args.h5_base:
        overrides["h5_base"] = os.path.abspath(args.h5_base)
    if args.temp_root:
        overrides["temp_root"] = os.path.abspath(args.temp_root)
    if args.log_dir:
        overrides["log_dir"] = os.path.abspath(args.log_dir)
    if args.run_tag:
        overrides["run_tag"] = args.run_tag

    return RunConfig(
        satellite=args.satellite,
        start=args.start,
        days=args.days,
        window=args.window,
        threads_per_file=args.threads,
        max_attempts=args.max_attempts,
        retry_backoff=args.retry_backoff,
        retry_rounds=args.retry_rounds,
        retry_round_interval=args.retry_round_interval,
        breaker_threshold=args.breaker_threshold,
        breaker_cooldown=args.breaker_cooldown,
        keep_zip_dir=os.path.abspath(args.keep_zip_dir) if args.keep_zip_dir else None,
        log_level=args.log_level.upper(),
        term_level=args.term_level.upper(),
        heartbeat_interval=args.heartbeat,
        ui_heartbeat_interval=args.ui_heartbeat,
        stall_timeout=args.stall_timeout,
        monitor_stall_timeout=args.monitor_stall_timeout,
        max_restarts=args.max_restarts,
        **overrides,
    )


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    mode = "monitor"                     # 默认入口就是 monitor
    if raw and raw[0] in ("monitor", "run"):
        mode = raw.pop(0)

    args = build_parser().parse_args(raw)
    cfg = _build_config(args)

    if mode == "run":                    # 业务进程（monitor 的子进程，或手工调试）
        logsetup.setup_pipeline_logging(cfg)
        counters = run(cfg, limit=args.limit)
        # 有失败景用专用码 3：1 留给 Python 未捕获异常，否则 monitor 会把崩溃当正常结束
        blocked = counters["failed"] + counters["catalog_failed"]
        return EXIT_OK if blocked == 0 else EXIT_PARTIAL

    from . import monitor
    return monitor.main(cfg, raw)


if __name__ == "__main__":
    sys.exit(main())