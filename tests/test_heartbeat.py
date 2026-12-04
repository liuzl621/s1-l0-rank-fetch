"""心跳与并发启动保护的回归（不联网、不等待真实分钟级时间）。

锁死的口径：
1. 心跳文件被周期刷新，内容含 pid/stage；
2. **停滞时停止刷新 mtime**——这是 monitor 判死的唯一依据；
3. ``pause`` 期间照常刷新，避免把"合理静默"误判成卡死；
4. 同一运行目录已有存活进程时拒绝启动。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

import pytest

from s1l0fetch.watchdog import (Heartbeat, ensure_single_instance, estimate_eta,
                                format_duration)


def _hb(tmp_path, **kwargs) -> Heartbeat:
    params = dict(interval=0.02, ui_interval=10.0, stall_timeout=0.15)
    params.update(kwargs)
    return Heartbeat(str(tmp_path / "heartbeat.json"), **params)


def test_heartbeat_writes_json_and_stops(tmp_path):
    hb = _hb(tmp_path).start()
    try:
        time.sleep(0.15)
        data = json.loads((tmp_path / "heartbeat.json").read_text(encoding="utf-8"))
        assert data["pid"] == os.getpid()
        assert data["stage"] == "init"
    finally:
        hb.stop()


def test_stalled_heartbeat_stops_refreshing_mtime(tmp_path):
    """停滞时必须停止刷新：否则 monitor 永远看不到"卡死"。"""
    hb = _hb(tmp_path).start()
    try:
        hb.enter("download", "S1C_X")
        time.sleep(0.4)                      # idle 远超 0.15s → 进入停滞
        first = os.path.getmtime(tmp_path / "heartbeat.json")
        time.sleep(0.3)
        second = os.path.getmtime(tmp_path / "heartbeat.json")
        assert first == second
    finally:
        hb.stop()


def test_pause_keeps_refreshing(tmp_path):
    """退避/冷却期间不算卡死：心跳照常刷新。"""
    hb = _hb(tmp_path).start()
    try:
        hb.pause(1.0, "熔断冷却")
        time.sleep(0.4)
        first = os.path.getmtime(tmp_path / "heartbeat.json")
        time.sleep(0.3)
        assert os.path.getmtime(tmp_path / "heartbeat.json") > first
    finally:
        hb.stop()


def test_progress_resets_idle(tmp_path):
    hb = _hb(tmp_path).start()
    try:
        time.sleep(0.25)
        assert hb.idle_seconds > 0.15
        hb.tick(1024)
        assert hb.idle_seconds < 0.15
    finally:
        hb.stop()


def test_background_tick_does_not_mask_foreground_stall(tmp_path):
    """A/B 重叠：后台下载只累计字节，不能给卡死的前台续命。"""
    hb = _hb(tmp_path)
    try:
        hb.foreground("write", "S1C_X")
        time.sleep(0.2)
        for _ in range(5):
            hb.tick_bg(1024)
            time.sleep(0.03)
        assert hb.idle_seconds > 0.15
        hb.tick()                            # 真正的前台进度才能清零
        assert hb.idle_seconds < 0.15
    finally:
        hb.stop()


def test_foreground_pause_is_ignored(tmp_path):
    """后台下载的重试退避不能把前台卡死标记成“合理静默”。"""
    hb = _hb(tmp_path)
    try:
        hb.foreground("write", "S1C_X")
        hb.pause(10.0, "下载重试退避")
        assert hb.snapshot()["paused"] is False
    finally:
        hb.stop()


def test_foreground_stage_wins_display(tmp_path):
    hb = _hb(tmp_path)
    try:
        hb.foreground("write", "S1C_X")
        hb.enter("download", "S1C_Y")        # 后台线程同时报了下载阶段
        snap = hb.snapshot()
        assert (snap["stage"], snap["scene"]) == ("write", "S1C_X")
        assert snap["fg_stage"] == "write"
    finally:
        hb.stop()


def test_end_foreground_restores_background_progress(tmp_path):
    hb = _hb(tmp_path)
    try:
        hb.foreground("decode", "4 景")
        hb.end_foreground()
        hb.tick_bg(1024)
        assert hb.idle_seconds < 0.05
    finally:
        hb.stop()


def test_ensure_single_instance_rejects_live_pid(tmp_path):
    # 必须是"别的存活进程"：本进程自己的 pid 会被跳过（同一进程重复调 run 的容忍）
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
    try:
        path = tmp_path / "heartbeat.json"
        path.write_text(json.dumps({"pid": proc.pid}), encoding="utf-8")
        with pytest.raises(RuntimeError):
            ensure_single_instance(str(path))
    finally:
        proc.kill()
        proc.wait()


def test_ensure_single_instance_allows_dead_pid(tmp_path):
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    path = tmp_path / "heartbeat.json"
    path.write_text(json.dumps({"pid": proc.pid}), encoding="utf-8")
    ensure_single_instance(str(path))        # 不抛即通过


@pytest.mark.parametrize("seconds,expected", [
    (0, "0s"), (42, "42s"), (90, "1m30s"), (3600, "1h00m"), (6750, "1h52m"),
])
def test_format_duration(seconds, expected):
    assert format_duration(seconds) == expected


def test_estimate_eta_only_for_current_phase():
    assert estimate_eta(0, 0, 10) is None        # 一景未完成
    assert estimate_eta(120, 2, 10) is None      # 样本不足（< 3）
    assert estimate_eta(300, 3, 10) == 700.0     # 100s/景 × 剩 7 景
    assert estimate_eta(300, 10, 10) == 0.0      # 已完成


def test_begin_phase_resets_progress(tmp_path):
    hb = _hb(tmp_path).start()
    try:
        hb.begin_phase("第 2/12 天", 100)
        hb.advance()
        hb.advance()
        snap = hb.snapshot()
        assert snap["phase"] == "第 2/12 天"
        assert (snap["done"], snap["total"]) == (2, 100)
        assert snap["eta_seconds"] is None       # 样本不足，界面显示“估算中”
    finally:
        hb.stop()