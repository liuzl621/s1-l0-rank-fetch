"""真实 S1C dat 的端到端基准（重数据用例，缺文件自动跳过）。

锁死的量：每 swath 6 个有效 burst、IW3 有 8-packet 碎片且不被选中、
rank 行数 = 该 chunk 的 Rank 列（IW3 为 10，含碎片拼接）、noise 整块行数 = packet 数。

可用环境变量 ``S1L0FETCH_REAL_DAT`` 指向任意 S1C IW RAW dat 覆盖默认路径。
"""

from __future__ import annotations

import os

import pytest

from s1l0fetch.config import SWATH_NUMBERS
from s1l0fetch.l0rules import L0Scene

DEFAULT_DAT = (
    "/data2/liuzhiliang_data/raw_data/IW/Gibraltar/"
    "S1C_IW_RAW__0SDV_20260203T181718_20260203T181750_006195_00C6FC_35EC.SAFE/"
    "s1c-iw-raw-s-vh-20260203t181718-20260203t181750-006195-00c6fc.dat"
)
DAT = os.environ.get("S1L0FETCH_REAL_DAT", DEFAULT_DAT)

pytestmark = pytest.mark.skipif(
    not os.path.exists(DAT), reason=f"真实 dat 不存在：{DAT}")


@pytest.fixture(scope="module")
def scene() -> L0Scene:
    return L0Scene(DAT)


def test_fragments_exist_and_not_selected(scene: L0Scene):
    fragments = scene.fragment_ids()
    assert fragments, "S1C 的 IW3 应当存在 8-packet 前置碎片"

    for swath_num in SWATH_NUMBERS.values():
        bursts = scene.valid_burst_ids(swath_num)
        assert len(bursts) == 6, f"swath{swath_num} 有效 burst 数 {len(bursts)}"
        assert not (set(bursts) & fragments), f"swath{swath_num} 选中了碎片 {bursts}"


def test_rank_rows_include_fragment_splice(scene: L0Scene):
    """IW3 主块的 rank = 碎片 8 行 + 主块头 2 行 = Rank(10) 行。"""
    swath_num = 12
    main = scene.valid_burst_ids(swath_num)[0]
    rows = scene.rank_rows(main)
    assert rows.shape[0] == 10
    assert rows.dtype.name == "complex64"


def test_noise_block_is_whole_chunk(scene: L0Scene):
    noise = scene.noise_chunks_by_swath()
    chunk = noise[10][0]
    block = scene.noise_block(chunk)
    info = scene.chunk_info(chunk)
    assert block.shape == (info["packets"], info["quads"])
    assert info["packets"] == 8