"""日志双通道的回归（不联网、不碰解码器）。

锁死两件事：
1. 业务 INFO 只进文件、不进终端；WARNING 与里程碑"文件 + 终端"都要有；
2. 日志文件名按运行 tag 命名，monitor 与业务日志可配对。
"""

from __future__ import annotations

import io
import logging
from datetime import date

import pytest

from s1l0fetch import logsetup
from s1l0fetch.config import RunConfig


def _cfg(tmp_path, **kwargs) -> RunConfig:
    params = dict(satellite="s1c", start=date(2025, 10, 1), days=1,
                  log_dir=str(tmp_path), run_tag="20261126_120000")
    params.update(kwargs)
    return RunConfig(**params)


@pytest.fixture(autouse=True)
def _reset_logging():
    yield
    logsetup._clear(logging.getLogger())
    logsetup._clear(logging.getLogger(logsetup.UI_LOGGER))


def test_pipeline_logging_splits_file_and_terminal(tmp_path):
    stream = io.StringIO()
    path = logsetup.setup_pipeline_logging(_cfg(tmp_path), stream=stream)

    assert path.endswith("fetch_20261126_120000_s1c.log")
    logging.getLogger("s1l0fetch.demo").info("业务细节")
    logging.getLogger("s1l0fetch.demo").warning("警告行")
    logsetup.ui("里程碑行")
    for handler in logging.getLogger().handlers:
        handler.flush()

    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    assert "业务细节" in text          # 全量业务日志进文件
    assert "警告行" in text
    assert "里程碑行" in text

    term = stream.getvalue()
    assert "业务细节" not in term      # INFO 不上终端
    assert "警告行" in term            # WARNING 上终端
    assert term.count("里程碑行") == 1  # 里程碑只在终端出现一次（不重复）


def test_term_level_is_adjustable(tmp_path):
    stream = io.StringIO()
    logsetup.setup_pipeline_logging(_cfg(tmp_path, term_level="DEBUG"), stream=stream)
    logging.getLogger("s1l0fetch.demo").info("业务细节")
    assert "业务细节" in stream.getvalue()


def test_monitor_logging_prefix_and_file(tmp_path):
    stream = io.StringIO()
    cfg = _cfg(tmp_path)
    logger = logsetup.setup_monitor_logging(cfg, stream=stream)
    logger.info("守护事件")

    with open(cfg.monitor_log_file, encoding="utf-8") as fh:
        assert "守护事件" in fh.read()
    term = stream.getvalue()
    assert "[monitor]" in term and "守护事件" in term