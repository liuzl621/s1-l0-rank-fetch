"""ZIP 解压过滤与 H5 原子写入的回归（本地小样本，不联网）。"""

from __future__ import annotations

import json
import os
import zipfile

import h5py
import numpy as np
import pytest

from s1l0fetch import extract
from s1l0fetch.h5store import H5Store


def _make_zip(path: str) -> None:
    """模拟 0SDV 包内容：annotation/index/两种极化的 measurement dat。"""
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("S1C_X.SAFE/annotation/s1c-iw-raw-s-vh-t-annot.dat", b"annot")
        zf.writestr("S1C_X.SAFE/annotation/s1c-iw-raw-s-vv-t-annot.dat", b"annot")
        zf.writestr("S1C_X.SAFE/measurement/s1c-iw-raw-s-vh-t-index.dat", b"index")
        zf.writestr("S1C_X.SAFE/measurement/s1c-iw-raw-s-vh-t.dat", b"vh-payload" * 100)
        zf.writestr("S1C_X.SAFE/measurement/s1c-iw-raw-s-vv-t.dat", b"vv-payload" * 100)


def test_find_dat_member_skips_annotation_and_other_polarization(tmp_path):
    zpath = str(tmp_path / "S1C_X.zip")
    _make_zip(zpath)

    vh = extract.find_dat_member(zpath, "s1c", "vh")
    vv = extract.find_dat_member(zpath, "s1c", "vv")
    assert vh.endswith("s1c-iw-raw-s-vh-t.dat")
    assert vv.endswith("s1c-iw-raw-s-vv-t.dat")
    with pytest.raises(extract.NoTargetError):
        extract.find_dat_member(zpath, "s1d", "vh")


def test_extract_dat_writes_and_checks_size(tmp_path):
    zpath = str(tmp_path / "S1C_X.zip")
    _make_zip(zpath)

    out = extract.extract_dat(zpath, "s1c", "vv", str(tmp_path))
    assert os.path.basename(out) == "s1c-iw-raw-s-vv-t.dat"
    with open(out, "rb") as f:
        assert f.read() == b"vv-payload" * 100


def test_h5store_atomic_write_and_completion(tmp_path):
    store = H5Store(str(tmp_path))
    scene = "S1C_SCENE"
    h5_path = str(tmp_path / "cloud_rank_data_vh_swath2_s1c.h5")
    rank_h5 = [h5_path, str(tmp_path / "cloud_rank_data_vh_swath1_s1c.h5")]
    noise_h5 = [str(tmp_path / "cloud_rank_data_vh_swath2_noise_s1c.h5")]

    assert store.scene_done(rank_h5 + noise_h5, scene) is False

    payload = {"b8_rank": np.arange(20, dtype=np.complex64).reshape(10, 2)}
    chunks = {"echo_swath_10": [2], "cal_tx": [3]}
    store.write_scene(h5_path, scene, "s1c-iw-raw-s-vh", "swath2", payload,
                      scene_attrs={"chunks_summary": json.dumps(chunks)})

    with h5py.File(h5_path, "r") as f:
        assert f[scene].attrs["status"] == "stored"
        assert json.loads(f[scene].attrs["chunks_summary"]) == chunks
        group = f[scene]["s1c-iw-raw-s-vh"]["swath2"]
        assert list(group) == ["b8_rank"]
        assert group["b8_rank"].shape == (10, 2)
        assert group["b8_rank"].dtype == np.complex64

    # 旧版（只有 status、没有 chunks_summary）不算完成，会触发重新下载
    legacy_h5 = str(tmp_path / "legacy.h5")
    store.write_scene(legacy_h5, "LEGACY", "s1c-iw-raw-s-vh", "swath2", payload)
    assert store.has_scene(legacy_h5, "LEGACY") is False

    # 沙箱文件不应残留
    assert not [n for n in os.listdir(tmp_path) if n.startswith("sandbox_")]
    assert store.has_scene(h5_path, scene) is True
    assert store.has_scene(h5_path, "OTHER") is False