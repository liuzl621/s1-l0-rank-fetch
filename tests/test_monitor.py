"""monitor 守护逻辑的回归（假子进程，不真跑 pipeline、不联网）。

锁死五条：
1. 退出码 0 / 3 视为正常结束，不再重启（3 = 有失败景）；
2. Python 崩溃的 1 与其它异常退出码 → 重启，直到超过 ``max_restarts``；
3. 本轮启动后心跳一直不出现 → 先终止子进程再重启；
4. 上一轮遗留的旧心跳不能被算作本轮停滞；
5. 超限后返回非 0，不会无限重启。
"""

from __future__ import annotations

import os

from s1l0fetch.config import EXIT_PARTIAL
from s1l0fetch.monitor import EXIT_UNSTABLE, Monitor


class FakeChild:
    """按脚本"活着 N 次 poll 后退出"的假子进程。"""

    def __init__(self, exit_code: int, alive_polls: int = 2) -> None:
        self.pid = 4321
        self.exit_code = exit_code
        self.alive_polls = alive_polls
        self.polls = 0
        self.terminated = False
        self.killed = False

    def poll(self):
        if self.terminated:
            return -15
        if self.killed:
            return -9
        self.polls += 1
        return self.exit_code if self.polls > self.alive_polls else None

    def terminate(self) -> None:
        self.terminated = True

    def kill(self) -> None:
        self.killed = True

    def wait(self, timeout=None) -> int:
        return self.poll()

def _monitor(tmp_path, codes, **kwargs) -> tuple[Monitor, list[FakeChild]]:
    spawned: list[FakeChild] = []
    queue = list(codes)

    def spawn(cmd):
        child = FakeChild(queue.pop(0) if queue else 0)
        spawned.append(child)
        return child

    params = dict(stall_timeout=1e9, max_restarts=3, restart_backoff=0.0,
                  spawn=spawn, sleep=lambda seconds: None)
    params.update(kwargs)
    return Monitor(["python", "-m", "s1l0fetch", "run"],
                   str(tmp_path / "heartbeat.json"), **params), spawned

def test_normal_exit_is_not_restarted(tmp_path):
    monitor, spawned = _monitor(tmp_path, [0])
    assert monitor.run() == 0
    assert len(spawned) == 1

def test_partial_exit_code_is_not_restarted(tmp_path):
    """rc=3 表示"有失败景"，属于正常结束：重启只会无限重刷。"""
    monitor, spawned = _monitor(tmp_path, [EXIT_PARTIAL])
    assert monitor.run() == EXIT_PARTIAL
    assert len(spawned) == 1

def test_python_crash_exit_code_one_triggers_restart(tmp_path):
    """rc=1 是 Python 未捕获异常的码，必须当崩溃处理（不能被当成"部分成功"）。"""
    monitor, spawned = _monitor(tmp_path, [1, 0])
    assert monitor.run() == 0
    assert len(spawned) == 2

def test_abnormal_exit_triggers_restart(tmp_path):
    monitor, spawned = _monitor(tmp_path, [7, 0])
    assert monitor.run() == 0
    assert len(spawned) == 2

def test_restart_limit_is_enforced(tmp_path):
    monitor, spawned = _monitor(tmp_path, [7, 7, 7, 7], max_restarts=1)
    assert monitor.run() == EXIT_UNSTABLE
    assert len(spawned) == 2          # 首次 + 1 次重启

def test_stale_heartbeat_kills_child(tmp_path):
    """心跳一直不出现（子进程卡住）→ 必须被杀。"""

    class AdvancingClock:
        def __init__(self) -> None:
            self.t = 0.0

        def __call__(self) -> float:
            self.t += 10.0            # 每次读时间都前进 10s，无须真等待
            return self.t

    monitor, spawned = _monitor(tmp_path, [0], stall_timeout=5.0, max_restarts=0,
                                now=AdvancingClock())
    assert monitor.run() == EXIT_UNSTABLE
    assert spawned[0].terminated or spawned[0].killed

def test_old_heartbeat_from_previous_run_is_ignored(tmp_path):
    """同一起始日期重跑时，上一轮遗留的旧心跳不能被当成本轮停滞。"""
    heartbeat = tmp_path / "heartbeat.json"
    heartbeat.write_text("{}", encoding="utf-8")
    os.utime(heartbeat, (100.0, 100.0))          # 很久以前的心跳

    monitor, spawned = _monitor(tmp_path, [0], stall_timeout=5.0,
                                now=lambda: 1000.0)   # 本轮刚开始
    assert monitor.run() == 0
    assert len(spawned) == 1
    assert not spawned[0].terminated

def test_beat_age_uses_later_of_mtime_and_start(tmp_path):
    heartbeat = tmp_path / "heartbeat.json"
    heartbeat.write_text("{}", encoding="utf-8")
    os.utime(heartbeat, (800.0, 800.0))

    monitor, _ = _monitor(tmp_path, [], now=lambda: 1000.0)
    assert monitor._beat_age(started=900.0) == 100.0    # 本轮启动更晚 → 以启动时间为准
    assert monitor._beat_age(started=700.0) == 200.0    # 心跳比启动新 → 以 mtime 为准