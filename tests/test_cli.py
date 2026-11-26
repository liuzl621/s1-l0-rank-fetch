"""CLI 与 RunConfig 的默认值一致性（不联网）。

锁死一条教训：CLI 里重复写一份默认值，会让 config 的改动静默失效
（曾出现 config 写 `window=12`、CLI 写 `default=4`，用户指令永远按 4 景并发）。
"""

from __future__ import annotations

from s1l0fetch.cli import _build_config, build_parser
from s1l0fetch.config import DEFAULT_THREADS, DEFAULT_WINDOW, RunConfig


def test_cli_defaults_match_run_config():
    cfg = _build_config(build_parser().parse_args(["--start", "2026-01-01", "--days", "12"]))
    base = RunConfig(start=cfg.start, days=cfg.days)

    assert cfg.window == base.window == DEFAULT_WINDOW
    assert cfg.threads_per_file == base.threads_per_file == DEFAULT_THREADS
    assert cfg.retry_rounds == base.retry_rounds
    assert cfg.breaker_threshold == base.breaker_threshold
    assert cfg.stall_timeout == base.stall_timeout
    assert cfg.monitor_stall_timeout == base.monitor_stall_timeout
    assert cfg.term_level == base.term_level == "WARNING"


def test_cli_can_override_window_and_threads():
    cfg = _build_config(build_parser().parse_args(
        ["--start", "2026-01-01", "--window", "6", "--threads", "16"]))
    assert cfg.window == 6
    assert cfg.threads_per_file == 16