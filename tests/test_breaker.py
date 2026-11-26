"""熔断状态机的回归（注入时钟，不等待真实时间）。

口径：连续失败达阈值才打开；冷却到期后半开；半开成功归零、失败立刻重开且冷却翻倍。
"""

from __future__ import annotations

from s1l0fetch.breaker import Breaker


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def test_opens_only_after_threshold():
    clock = FakeClock()
    breaker = Breaker(threshold=3, cooldown=10, max_cooldown=25, clock=clock)
    breaker.record_failure()
    breaker.record_failure()
    assert not breaker.cooling
    breaker.record_failure()
    assert breaker.cooling
    assert 9.0 < breaker.remaining() <= 10.0


def test_success_resets_everything():
    clock = FakeClock()
    breaker = Breaker(threshold=2, cooldown=10, max_cooldown=25, clock=clock)
    breaker.record_failure()
    breaker.record_success()
    assert breaker.failures == 0
    assert not breaker.cooling


def test_cooldown_doubles_after_half_open_failure():
    clock = FakeClock()
    breaker = Breaker(threshold=2, cooldown=10, max_cooldown=25, clock=clock)
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.cooling

    clock.advance(10)
    assert not breaker.cooling
    breaker.half_open()                 # 只差一次失败就重开
    breaker.record_failure()
    assert breaker.cooling
    assert 19.0 < breaker.remaining() <= 20.0      # 冷却翻倍


def test_cooldown_respects_ceiling():
    clock = FakeClock()
    breaker = Breaker(threshold=1, cooldown=10, max_cooldown=15, clock=clock)
    breaker.record_failure()            # 打开，span → 20 但受上限 15 限制
    clock.advance(10)
    breaker.half_open()
    breaker.record_failure()
    assert breaker.remaining() <= 15.0