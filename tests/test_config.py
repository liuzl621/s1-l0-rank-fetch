"""配置与命名的回归测试（不联网、不碰解码器）。"""

from __future__ import annotations

import os
from datetime import date

import pytest

from s1l0fetch.config import POLARIZATIONS, SWATHS, RunConfig


def _cfg(**kwargs) -> RunConfig:
    params = dict(satellite="s1c", start=date(2025, 10, 1), days=12)
    params.update(kwargs)
    return RunConfig(**params)


def test_dates_and_tags():
    cfg = _cfg()
    assert cfg.dates[0] == date(2025, 10, 1)
    assert cfg.dates[-1] == date(2025, 10, 12)
    assert cfg.start_tag == "2025_10_01"


def test_paths_carry_satellite_suffix():
    cfg = _cfg()
    assert cfg.run_dir.endswith("pull_cloud_data_2025_10_01_s1c")
    assert cfg.h5_dir.endswith("2025_10_01_s1c")
    assert cfg.h5_path("vh", "swath2", "rank").endswith(
        "cloud_rank_data_vh_swath2_s1c.h5")
    assert cfg.h5_path("vv", "swath3", "noise").endswith(
        "cloud_rank_data_vv_swath3_noise_s1c.h5")


def test_h5_base_is_bucketed_by_satellite():
    """基目录按卫星分桶：rank_and_noise_h5_s1a / _s1c / _s1d。"""
    s1a = _cfg(satellite="s1a")
    s1c = _cfg()
    s1d = _cfg(satellite="s1d")

    assert s1a.h5_dir == "/data2/liuzhiliang_data/rank_and_noise_h5_s1a/2025_10_01_s1a"
    assert s1a.h5_path("vh", "swath2", "rank").endswith(
        "cloud_rank_data_vh_swath2_s1a.h5")
    assert s1c.h5_dir == "/data2/liuzhiliang_data/rank_and_noise_h5_s1c/2025_10_01_s1c"
    assert s1d.h5_dir == "/data2/liuzhiliang_data/rank_and_noise_h5_s1d/2025_10_01_s1d"
    assert s1d.h5_path("vh", "swath2", "noise").endswith(
        "cloud_rank_data_vh_swath2_noise_s1d.h5")

    # 显示指定基目录时优先用显式值（不再分桶）
    custom = _cfg(h5_base="/tmp/my_h5")
    assert custom.h5_dir == "/tmp/my_h5/2025_10_01_s1c"


def test_all_h5_paths_cover_two_membership_dimensions():
    paths = _cfg().all_h5_paths()
    assert len(paths) == 2 * len(SWATHS) * 2          # 极化 × swath × (rank|noise)
    assert len(set(paths)) == len(paths)
    # 只看文件名：h5_base 默认就叫 rank_and_noise_h5，不能直接搜整个路径
    assert sum("_noise" in os.path.basename(p) for p in paths) == 2 * len(SWATHS)
    for pol in POLARIZATIONS:
        assert any(f"_{pol}_" in os.path.basename(p) for p in paths)


def test_log_and_heartbeat_paths():
    """日志按运行 tag 命名（monitor 与业务日志可配对）；心跳挂在运行目录下。"""
    cfg = _cfg(log_dir="/tmp/logs", run_tag="20261126_120000")
    assert cfg.log_file == "/tmp/logs/fetch_20261126_120000_s1c.log"
    assert cfg.monitor_log_file == "/tmp/logs/monitor_20261126_120000_s1c.log"
    assert cfg.heartbeat_file.endswith("pull_cloud_data_2025_10_01_s1c/heartbeat.json")


def test_fault_tolerance_defaults():
    """默认口径：不续传、终端只留 WARNING、末轮补跑 2 轮、monitor 10 分钟判死。"""
    cfg = _cfg()
    assert cfg.term_level == "WARNING"
    assert cfg.retry_rounds == 2
    assert cfg.monitor_stall_timeout == 600.0
    assert cfg.stall_timeout < cfg.monitor_stall_timeout   # 先进程内放弃，再由 monitor 兜底


def test_keep_zip_dir_defaults_to_off_and_requires_absolute_path():
    assert _cfg().keep_zip_dir is None
    with pytest.raises(ValueError):
        _cfg(keep_zip_dir="relative/path")
    assert _cfg(keep_zip_dir="/tmp/keep").keep_zip_dir == "/tmp/keep"


def test_invalid_parameters_rejected():
    with pytest.raises(ValueError):
        _cfg(satellite="s1b")
    with pytest.raises(ValueError):
        _cfg(days=0)
    with pytest.raises(ValueError):
        _cfg(window=0)
    with pytest.raises(ValueError):
        _cfg(threads_per_file=0)
    with pytest.raises(ValueError):
        _cfg(max_attempts=0)


def test_describe_mentions_effective_paths():
    text = _cfg().describe()
    assert "cloud_rank_data" not in text          # 配置描述只讲目录，不逐文件罗列
    assert "2025_10_01_s1c" in text
    assert "关闭" in text                          # 默认不保留整包