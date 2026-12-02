"""第 4 段（存储部分）：按场景原子写入 H5。

结构（与既有语料同构，便于直接对比/迁移）::

    <H5>/<scene>/<sat>-iw-raw-s-<pol>/<swath>/b<chunk>_{rank|noise}

写入策略：每景先写到 ``h5temp`` 下的沙箱文件，成功后再整组 copy 进主 H5 并打
``status='stored'``——任何中断都不会在主文件里留下半个景。
"""

from __future__ import annotations

import logging
import os
import uuid

import h5py
import numpy as np

logger = logging.getLogger(__name__)

SCENE_STATUS_KEY = "status"
SCENE_STATUS_DONE = "stored"
SCENE_CHUNKS_KEY = "chunks_summary"


class H5Store:
    """单场景原子写入 + 完成判定。"""

    def __init__(self, temp_dir: str) -> None:
        self._temp_dir = temp_dir

    # ── 完成判定 ─────────────────────────────────────────────────────
    @staticmethod
    def has_scene(h5_path: str, scene: str) -> bool:
        if not os.path.exists(h5_path):
            return False
        try:
            with h5py.File(h5_path, "r") as f:
                return (scene in f
                        and f[scene].attrs.get(SCENE_STATUS_KEY) == SCENE_STATUS_DONE
                        and SCENE_CHUNKS_KEY in f[scene].attrs)
        except OSError:
            return False

    def scene_done(self, h5_paths: list[str], scene: str) -> bool:
        """rank 全齐即算完成；若该景已有 noise 数据，则 noise 也必须全齐。"""
        rank_paths = [p for p in h5_paths if "_noise" not in os.path.basename(p)]
        noise_paths = [p for p in h5_paths if "_noise" in os.path.basename(p)]

        if not all(self.has_scene(p, scene) for p in rank_paths):
            return False
        noise_hits = [self.has_scene(p, scene) for p in noise_paths]
        if any(noise_hits) and not all(noise_hits):
            return False
        return True

    # ── 写入 ─────────────────────────────────────────────────────────
    def write_scene(self, h5_path: str, scene: str, data_type: str,
                    swath: str, datasets: dict[str, np.ndarray],
                    scene_attrs: dict | None = None) -> None:
        """把一组数据集以 ``<scene>/<data_type>/<swath>/<name>`` 原子写入。

        注意：写入时会**整组替换**该景分区 —— 调用方需保证“每景在每个 H5 文件里只写一次”
        （当前口径就是每文件只装一个 swath 的一种数据类型，所以天然成立）。

        Args:
            scene_attrs: 写到 ``<scene>`` group 上的属性（值须为 h5py 可存储类型，
                如 str/int/float/ndarray）；当前用于 ``chunks_summary``（JSON 字符串）。
        """
        if not datasets:
            return

        sandbox = os.path.join(self._temp_dir, f"sandbox_{uuid.uuid4().hex}.h5")
        try:
            with h5py.File(sandbox, "w") as fs:
                scene_group = fs.create_group(scene)
                if scene_attrs:
                    for key, value in scene_attrs.items():
                        scene_group.attrs[key] = value
                group = scene_group.create_group(data_type).create_group(swath)
                for name, array in datasets.items():
                    group.create_dataset(name, data=array, compression="gzip")

            with h5py.File(h5_path, "a") as fm, h5py.File(sandbox, "r") as fs:
                if scene in fm:
                    del fm[scene]
                fm.copy(fs[scene], scene)
                fm[scene].attrs[SCENE_STATUS_KEY] = SCENE_STATUS_DONE
        finally:
            if os.path.exists(sandbox):
                os.remove(sandbox)

        logger.debug("%s ← %s/%s/%s（%d 个数据集）",
                     os.path.basename(h5_path), scene, data_type, swath, len(datasets))