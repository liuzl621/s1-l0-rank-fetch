"""熔断：连续网络失败不再"一路失败到底"，而是冷却后继续。

为什么需要它
------------
一天可能有 400+ 景。ASF 整体抖动时，如果每景都独立重试 3 次，会把队列在几十分钟内
烧完、且日志刷满同一句错误。熔断把"连续 N 景网络类失败"当成上游故障信号：
进入冷却（指数放大、有上限），冷却结束后**半开**——放一次试探，成功就归零，
再失败立刻重新冷却。

状态机
------
``closed``  ──连续失败达阈值──▶  ``open``（冷却中）
``open``    ──冷却到期──▶        ``half_open``（放一次）
``half_open`` ──成功──▶          ``closed``（计数归零、冷却时长复位）
``half_open`` ──失败──▶          ``open``（冷却时长翻倍）
"""

from __future__ import annotations

import time


class Breaker:
    """连续失败熔断器。``clock`` 可注入，便于测试不等待真实时间。"""

    def __init__(self, threshold: int = 5, cooldown: float = 300.0,
                 max_cooldown: float = 3600.0, clock=time.monotonic) -> None:
        self.threshold = max(1, int(threshold))
        self.cooldown = float(cooldown)
        max_cooldown = float(max_cooldown)
        self.max_cooldown = max(self.cooldown, max_cooldown)
        self._clock = clock
        self.failures = 0
        self._span = self.cooldown
        self._until = 0.0

    # ── 状态 ─────────────────────────────────────────────────────────
    @property
    def cooling(self) -> bool:
        return self._clock() < self._until

    def remaining(self) -> float:
        return max(0.0, self._until - self._clock())

    # ── 事件 ─────────────────────────────────────────────────────────
    def record_success(self) -> None:
        self.failures = 0
        self._span = self.cooldown
        self._until = 0.0

    def record_failure(self) -> None:
        self.failures += 1
        if self.failures >= self.threshold:
            self._open()

    def half_open(self) -> None:
        """冷却结束：只差一次失败就重新打开（成功会由 record_success 归零）。"""
        self.failures = self.threshold - 1
        self._until = 0.0

    # ── 内部 ─────────────────────────────────────────────────────────
    def _open(self) -> None:
        self._until = self._clock() + self._span
        self._span = min(self._span * 2, self.max_cooldown)