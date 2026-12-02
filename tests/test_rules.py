"""业务规则的纯函数回归（不联网、不碰解码器）。

这些用例锁死三条口径：碎片判定、全部主 burst（碎片/chunk0 排除、不筛选）、
rank 拼接与宽度校验。
"""

from __future__ import annotations

import numpy as np
import pytest

from s1l0fetch.l0rules import (
    all_burst_chunk_ids,
    fragment_belongs_to_burst,
    is_short_echo_fragment,
    splice_rank_rows,
)


# ---------------------------------------------------------------------------
# 碎片判定
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("packets,signal,expected", [
    (8, "ECHO", True),
    (8, "echo", True),
    (8, "NOISE", False),          # S1C 的 noise 块同样是 8 packet，但不是 ECHO 碎片
    (1402, "ECHO", False),
    (1, "ECHO", False),
])
def test_is_short_echo_fragment(packets, signal, expected):
    assert is_short_echo_fragment(packets, signal) is expected


# ---------------------------------------------------------------------------
# 全部主 burst（不做筛选）
# ---------------------------------------------------------------------------
def test_all_burst_without_fragments():
    """S1A/S1B 结构：全部 echo chunk 都保留，仅排除 chunk 0。"""
    chunks = {10: [2, 8, 15], 11: [4, 11, 17], 12: [0, 6, 13]}
    assert all_burst_chunk_ids(chunks, set(), 10) == [2, 8, 15]
    assert all_burst_chunk_ids(chunks, set(), 11) == [4, 11, 17]
    assert all_burst_chunk_ids(chunks, set(), 12) == [6, 13]


def test_all_burst_excludes_fragments():
    """S1C/S1D 结构：IW3 的 8-packet 碎片不算独立 burst；其余全保留。"""
    chunks = {10: [2, 10], 11: [4, 12], 12: [0, 7, 8, 14, 15]}
    fragments = {7, 14}

    assert all_burst_chunk_ids(chunks, fragments, 10) == [2, 10]
    assert all_burst_chunk_ids(chunks, fragments, 11) == [4, 12]
    assert all_burst_chunk_ids(chunks, fragments, 12) == [8, 15]

    picked = set().union(*(all_burst_chunk_ids(chunks, fragments, n) for n in chunks))
    assert not (picked & fragments)
    assert 0 not in picked


# ---------------------------------------------------------------------------
# 碎片与主块的归属判定
# ---------------------------------------------------------------------------
def test_fragment_belongs_to_burst():
    assert fragment_belongs_to_burst((12, 19798), (12, 19798)) is True
    assert fragment_belongs_to_burst((12, 19798), (10, 23882)) is False


# ---------------------------------------------------------------------------
# rank 拼接
# ---------------------------------------------------------------------------
def test_splice_rank_rows_concatenates():
    fragment = np.arange(8 * 4, dtype=np.complex64).reshape(8, 4)
    head = np.ones((2, 4), dtype=np.complex64)
    merged = splice_rank_rows(fragment, head)
    assert merged.shape == (10, 4)
    assert np.array_equal(merged[:8], fragment)
    assert np.array_equal(merged[8:], head)


def test_splice_rank_rows_rejects_width_mismatch():
    with pytest.raises(ValueError):
        splice_rank_rows(np.zeros((8, 4), dtype=np.complex64),
                         np.zeros((2, 6), dtype=np.complex64))