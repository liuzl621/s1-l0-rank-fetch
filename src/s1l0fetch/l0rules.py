"""第 4 段（规则部分）：L0 包 → rank / noise 数组。

业务规格
--------
1. 8-packet 前置碎片是 **S1C/S1D** IW3 特有的：每个 burst 被解码器拆成
   「8-packet 前置碎片 + 主块」两个 ECHO chunk，碎片不是独立 burst。
   **S1A 没有碎片**：每个 echo chunk 就是独立 burst。
2. **下载阶段不做 rank 筛选**：每个 swath 的全部主 echo chunk（碎片、chunk 0 除外）
   都取 rank；不再按奇偶、不再按前一块校准类型筛选。chunk 0 的 rank 无前文，不取。
3. rank 行数取 chunk metadata 的 ``Rank`` 列（IW1/2/3 = 9/8/10）；当前块的前一块若是
   同一 burst 的碎片（仅 S1C/S1D），则 rank = 碎片全部行 + 本块头部剩余行，
   并要求同 swath、同距离点数。
4. noise = 整个 noise chunk（不做任何切片），一块一个存储单元；S1A 大部分景没有
   noise chunk，有就存、没有就跳过。
5. 每景的完整 chunk 汇总（``get_chunks_summary`` 原样，所有 key）单独返回，
   由存储层随景写入 H5；以后有可靠筛选标准时再基于它筛选。

纯函数（``is_short_echo_fragment`` / ``all_burst_chunk_ids`` /
``fragment_belongs_to_burst`` / ``splice_rank_rows``）不依赖解码器，单测直接覆盖；
``L0Scene`` 只负责 IO 编排。
"""

from __future__ import annotations

import logging

import numpy as np
import sentinel1decoder

from .config import FRAGMENT_SATELLITES

logger = logging.getLogger(__name__)

SHORT_ECHO_PACKETS = 8          # S1C/S1D IW3 前置碎片的 packet 数（固定 8）
ECHO_SIGNAL_NAME = "ECHO"


# ---------------------------------------------------------------------------
# 纯规则（无 IO，可单测）
# ---------------------------------------------------------------------------
def is_short_echo_fragment(packet_count: int, signal_type_name: str) -> bool:
    """8 个 packet 且信号类型为 ECHO → 是 IW3 的前置碎片，不是独立 burst。"""
    return packet_count == SHORT_ECHO_PACKETS and signal_type_name.upper() == ECHO_SIGNAL_NAME


def all_burst_chunk_ids(chunks_by_swath: dict[int, list[int]],
                        fragment_ids: set[int],
                        swath_num: int) -> list[int]:
    """某 swath 的全部主 burst chunk 号（碎片、chunk 0 除外，不做任何筛选）。"""
    return [chunk for chunk in chunks_by_swath[swath_num]
            if chunk not in fragment_ids and chunk != 0]


def fragment_belongs_to_burst(prev_ctx: tuple[int, int],
                              cur_ctx: tuple[int, int]) -> bool:
    """碎片是否与主块同属一个 burst：判定依据为 (swath_num, num_quads) 完全一致。"""
    return prev_ctx == cur_ctx


def splice_rank_rows(fragment_rows: np.ndarray, head_rows: np.ndarray) -> np.ndarray:
    """碎片行 + 主块头部行拼成完整 rank；距离点数不一致直接报错（不能混拼）。"""
    if fragment_rows.shape[1] != head_rows.shape[1]:
        raise ValueError(
            f"rank 拼接宽度不一致：碎片 {fragment_rows.shape[1]} 点 vs 主块 {head_rows.shape[1]} 点")
    return np.concatenate((fragment_rows, head_rows), axis=0)


# ---------------------------------------------------------------------------
# IO 编排：一个 dat 的 rank / noise 视图
# ---------------------------------------------------------------------------
class L0Scene:
    """一个 Level-0 dat 的 rank / noise 访问入口。

    解码器只用公开 API：``Level0File`` 读元数据、``Level0Decoder`` 按 packet 子集解码
    （只解 rank 头部若干行，不整块解码；``Level0Decoder`` 构建是惰性的，开销可忽略）。
    """

    def __init__(self, dat_path: str, satellite: str) -> None:
        self.path = dat_path
        self.satellite = satellite.lower()
        self._has_fragments = self.satellite in FRAGMENT_SATELLITES
        self._l0 = sentinel1decoder.Level0File(dat_path)
        self._decoder = sentinel1decoder.Level0Decoder(dat_path)
        self._meta_cache: dict[int, "object"] = {}
        self._ctx_cache: dict[int, tuple[int, int, str, int, int]] = {}

    # ── 元数据 ───────────────────────────────────────────────────────
    def _meta(self, chunk_id: int):
        if chunk_id not in self._meta_cache:
            self._meta_cache[chunk_id] = self._l0.get_acquisition_chunk_metadata(chunk_id)
        return self._meta_cache[chunk_id]

    def _ctx(self, chunk_id: int) -> tuple[int, int, str, int, int]:
        """(packet 数, swath 号, 信号类型名, 距离点数, rank 行数)"""
        if chunk_id not in self._ctx_cache:
            meta = self._meta(chunk_id)
            signal = meta["Signal Type"].iloc[0]
            self._ctx_cache[chunk_id] = (
                len(meta),
                int(meta["Swath Number"].iloc[0]),
                str(getattr(signal, "name", signal)).upper(),
                int(meta["Number of Quads"].iloc[0]) * 2,
                int(meta["Rank"].iloc[0]),
            )
        return self._ctx_cache[chunk_id]

    def chunks_by_swath(self) -> dict[int, list[int]]:
        """{swath 号: [echo chunk 号...]}（顺序沿用解码器的 chunk 汇总顺序）。"""
        summary = self._l0.get_chunks_summary()
        return {num: [int(c) for c in summary.get(f"echo_swath_{num}", [])]
                for num in (10, 11, 12)}

    def noise_chunks_by_swath(self) -> dict[int, list[int]]:
        """{swath 号: [noise chunk 号...]}。"""
        summary = self._l0.get_chunks_summary()
        return {num: [int(c) for c in summary.get(f"noise_swath_{num}", [])]
                for num in (10, 11, 12)}

    def fragment_ids(self) -> set[int]:
        """全部 8-packet 前置碎片的 chunk 号（仅 S1C/S1D；S1A 恒为空集）。"""
        if not self._has_fragments:
            return set()
        chunks = self.chunks_by_swath()
        return {chunk for ids in chunks.values() for chunk in ids
                if is_short_echo_fragment(self._ctx(chunk)[0], self._ctx(chunk)[2])}

    def chunk_info(self, chunk_id: int) -> dict:
        """该 chunk 的关键元数据（诊断与测试用）。"""
        packets, swath_num, signal, quads, rank = self._ctx(chunk_id)
        return {"packets": packets, "swath_num": swath_num, "signal": signal,
                "quads": quads, "rank": rank}

    def chunks_summary(self) -> dict[str, list[int]]:
        """完整 chunk 汇总（``get_chunks_summary`` 原样，所有 key，int 化）。"""
        return {str(key): [int(c) for c in ids]
                for key, ids in self._l0.get_chunks_summary().items()}

    # ── 选择 ─────────────────────────────────────────────────────────
    def all_burst_ids(self, swath_num: int) -> list[int]:
        """该 swath 的全部主 burst（碎片、chunk 0 除外；不做任何 rank 筛选）。"""
        return all_burst_chunk_ids(self.chunks_by_swath(), self.fragment_ids(), swath_num)

    # ── 解码 ─────────────────────────────────────────────────────────
    def _decode_rows(self, chunk_id: int, rows: int) -> np.ndarray:
        meta = self._meta(chunk_id)
        n = min(int(rows), len(meta))
        quads = self._ctx(chunk_id)[3]
        if n <= 0:
            return np.zeros((0, quads), dtype=np.complex64)
        return self._decoder.decode_packets(meta.iloc[:n])

    def rank_rows(self, chunk_id: int) -> np.ndarray:
        """该 burst 的 rank 回波（碎片 + 主块头部拼接后为 ``Rank`` 行）。

        S1A 无碎片：直接取本块头部 ``Rank`` 行，不做任何拼接。
        """
        _, swath, _, quads, rank = self._ctx(chunk_id)
        own_head = self._decode_rows(chunk_id, rank)
        if not self._has_fragments:
            return own_head

        prev = chunk_id - 1
        if prev < 0 or prev not in self._l0.acquisition_chunks:
            return own_head

        prev_packets, prev_swath, prev_signal, prev_quads, _ = self._ctx(prev)
        if not is_short_echo_fragment(prev_packets, prev_signal):
            return own_head
        if not fragment_belongs_to_burst((prev_swath, prev_quads), (swath, quads)):
            logger.warning("chunk %d 的前块 %d 是短 echo 块但不同属（swath/quads 不一致），跳过拼接",
                           chunk_id, prev)
            return own_head

        fragment = self._decode_rows(prev, prev_packets)
        remain = rank - fragment.shape[0]
        if remain <= 0:
            return fragment
        return splice_rank_rows(fragment, self._decode_rows(chunk_id, remain))

    def noise_block(self, chunk_id: int) -> np.ndarray:
        """整个 noise chunk（一个 noise 一个存储单元）。"""
        return self._l0.get_acquisition_chunk_data(chunk_id)