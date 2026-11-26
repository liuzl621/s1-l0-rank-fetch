"""第 3 段：ZIP → 目标极化的 measurement ``.dat``。

只解出「回波测量 dat」：``-annot.dat`` / ``-index.dat`` 以及另一种极化一律不解，
解完立刻交由第 4 段消费（调用方负责删除）。
"""

from __future__ import annotations

import logging
import os
import zipfile

logger = logging.getLogger(__name__)

IO_BLOCK = 8 * 1024 * 1024


class NoTargetError(Exception):
    """ZIP 内没有该卫星该极化的 measurement dat。"""


def find_dat_member(zip_path: str, satellite: str, polar: str) -> str:
    """返回 ZIP 内目标 dat 的条目名；没有则抛 ``NoTargetError``。"""
    marker = f"{satellite}-iw-raw-s-{polar}".lower()
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            low = name.lower()
            if not low.endswith(".dat"):
                continue
            if low.endswith("-annot.dat") or low.endswith("-index.dat"):
                continue
            if marker in low:
                return name
    raise NoTargetError(f"{os.path.basename(zip_path)} 内无 {marker} 的 measurement dat")


def extract_dat(zip_path: str, satellite: str, polar: str, out_dir: str,
                on_bytes=None) -> str:
    """把目标 dat 流式解到 ``out_dir`` 并校验大小，返回本地路径。

    Args:
        on_bytes: 可选回调，每写出一块调用一次（传本次新增字节数），用于心跳打点。
    """
    member = find_dat_member(zip_path, satellite, polar)
    out_path = os.path.join(out_dir, os.path.basename(member))

    with zipfile.ZipFile(zip_path) as zf:
        info = zf.getinfo(member)
        with zf.open(info) as src, open(out_path, "wb") as dst:
            while True:
                block = src.read(IO_BLOCK)
                if not block:
                    break
                dst.write(block)
                if on_bytes is not None:
                    on_bytes(len(block))

    written = os.path.getsize(out_path)
    if written != info.file_size:
        os.remove(out_path)
        raise OSError(f"解压后大小不符: {written}/{info.file_size}（{member}）")

    logger.info("解压完成：%s（%.2f GB）", os.path.basename(out_path), written / 2 ** 30)
    return out_path