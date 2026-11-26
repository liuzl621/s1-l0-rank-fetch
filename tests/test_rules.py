"""业务规则的纯函数回归（不联网、不碰解码器）。

这些用例锁死四条口径：碎片判定、碎片不占排序号、奇偶保留偶数、rank 拼接与宽度校验。
"""

from __future__ import annotations

import numpy as np
import pytest

from s1l0fetch.l0rules import (
    fragment_belongs_to_burst,
    is_short_echo_fragment,
    select_valid_chunk_ids,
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
# 有效 burst 选择
# ---------------------------------------------------------------------------
def test_select_valid_without_fragments():
    """S1A/S1B 结构：三 swath 交替、无碎片 → 步长 3，按全局排序号取偶数。"""
    chunks = {10: [2, 8, 15], 11: [4, 11, 17], 12: [0, 6, 13]}
    assert select_valid_chunk_ids(chunks, set(), 10) == [2, 15]
    assert select_valid_chunk_ids(chunks, set(), 11) == [11]
    assert select_valid_chunk_ids(chunks, set(), 12) == [6]


def test_select_valid_excludes_fragments():
    """S1C/S1D 结构：IW3 有 8-packet 碎片 → 碎片不占排序号，也不会被选中。"""
    chunks = {10: [2, 10], 11: [4, 12], 12: [0, 7, 8, 14, 15]}
    fragments = {7, 14}

    assert select_valid_chunk_ids(chunks, fragments, 10) == [2]
    assert select_valid_chunk_ids(chunks, fragments, 11) == [12]
    assert select_valid_chunk_ids(chunks, fragments, 12) == [8]

    picked = set().union(*(select_valid_chunk_ids(chunks, fragments, n) for n in chunks))
    assert not (picked & fragments)


def test_fragment_participation_breaks_parity():
    """反证：碎片若参与排序，奇偶口径全乱（这正是必须排除的原因）。"""
    chunks = {10: [2, 10], 11: [4, 12], 12: [0, 7, 8, 14, 15]}
    with_frag = select_valid_chunk_ids(chunks, set(), 12)
    without_frag = select_valid_chunk_ids(chunks, {7, 14}, 12)
    assert with_frag != without_frag
    assert 7 in with_frag or 14 in with_frag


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