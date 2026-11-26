"""第 1 段：ASF 检索 → 景清单。

只做一件事：把「卫星 + 日期区间（+ 可选 AOI）」翻译成待下载的 ZIP 列表。
口径固定为 IW / RAW / 0SDV（VV+VH 双极化），0SDH 等其它产品一律剔除。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, time

import asf_search as asf

logger = logging.getLogger(__name__)

PRODUCT_MARKER = "_0SDV_"      # 只要 VV+VH 双极化产品
BEAM_MODE = asf.BEAMMODE.IW


class CatalogError(Exception):
    """检索失败（上游不可用、卫星平台枚举缺失且无兜底命中）。"""


@dataclass(frozen=True)
class Scene:
    """一个待下载的景。"""
    name: str
    url: str
    start_time: str


def _platform(satellite: str):
    """把 ``s1c`` 映射成 ``asf.PLATFORM.SENTINEL1C``；枚举缺失时返回 None（走景名前缀兜底）。"""
    name = f"SENTINEL1{satellite[-1].upper()}"
    platform = getattr(asf.PLATFORM, name, None)
    if platform is None:
        logger.warning("当前 asf_search(%s) 无 PLATFORM.%s，改用景名前缀 %s_ 过滤",
                       getattr(asf, "__version__", "?"), name, satellite.upper())
    return platform


def search(satellite: str, day: date, aoi: str | None = None) -> list[Scene]:
    """检索某一天（UTC）的全部 0SDV 景。"""
    start = datetime.combine(day, time.min).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = datetime.combine(day, time.max).strftime("%Y-%m-%dT%H:%M:%SZ")

    kwargs = {
        "processingLevel": [asf.PRODUCT_TYPE.RAW],
        "start": start,
        "end": end,
        "beamMode": [BEAM_MODE],
    }
    platform = _platform(satellite)
    if platform is not None:
        kwargs["platform"] = [platform]
    if aoi:
        kwargs["intersectsWith"] = aoi

    try:
        results = asf.search(**kwargs)
    except Exception as exc:
        raise CatalogError(f"ASF 检索失败: {type(exc).__name__}: {exc}") from exc

    scenes: list[Scene] = []
    dropped = 0
    for item in results:
        props = item.properties
        name = str(props.get("sceneName", ""))
        if platform is None and not name.upper().startswith(f"{satellite.upper()}_"):
            dropped += 1
            continue
        if PRODUCT_MARKER not in name.upper():
            dropped += 1
            continue
        scenes.append(Scene(name=name, url=props["url"], start_time=str(props.get("startTime", ""))))

    scenes.sort(key=lambda s: s.start_time)
    logger.info("%s %s：检索到 %d 景（剔除非 0SDV/非目标卫星 %d 景）",
                satellite, day, len(scenes), dropped)
    return scenes