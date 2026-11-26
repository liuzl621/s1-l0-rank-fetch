"""Sentinel-1C/1D Level-0 纯下载链路：整包 ZIP → dat → rank/noise H5。"""

from __future__ import annotations

from .config import RunConfig
from .pipeline import run

__all__ = ["RunConfig", "run"]
__version__ = "0.1.0"