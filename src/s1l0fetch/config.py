"""运行配置：一次运行的全部可调参数（单一 dataclass，构造即校验）。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

# ── 固定口径（不做配置项）───────────────────────────────────────────────
# IW RAW 的 echo/noise 都只有这三个 swath，必须全做
SWATHS: tuple[str, ...] = ("swath1", "swath2", "swath3")
SWATH_NUMBERS: dict[str, int] = {"swath1": 10, "swath2": 11, "swath3": 12}
# 0SDV = VV+VH 双极化；两种都要入库
POLARIZATIONS: tuple[str, ...] = ("vh", "vv")
SUPPORTED_SATELLITES: tuple[str, ...] = ("s1a", "s1c", "s1d")
# IW3 的 8-packet 前置碎片只有 S1C/S1D 有；S1A 每个 echo chunk 就是独立 burst
FRAGMENT_SATELLITES: tuple[str, ...] = ("s1c", "s1d")

DEFAULT_H5_ROOT = os.environ.get("S1L0FETCH_H5_ROOT", "/data2/liuzhiliang_data")
_H5_BASE_OVERRIDE = os.environ.get("S1L0FETCH_H5_BASE")   # 可选：显式覆盖，不再按卫星分桶
DEFAULT_TEMP_ROOT = os.environ.get("S1L0FETCH_TEMP_ROOT", "/home/liuzhiliang/src/pulled_data")
DEFAULT_LOG_DIR = os.environ.get(
    "S1L0FETCH_LOG_DIR", "/home/liuzhiliang/src/s1-l0-rank-fetch/logs")

LOG_LEVELS: tuple[str, ...] = ("DEBUG", "INFO", "WARNING", "ERROR")

# 默认并发（dataclass 与 CLI 共用，避免两处各写一份导致默认值漂移）
DEFAULT_WINDOW = 12
DEFAULT_THREADS = 8

# ── 进程间退出码协议（pipeline ↔ monitor）──────────────────────────────
# 不能用 1 表示"有失败景"：Python 未捕获异常也返回 1，monitor 会把崩溃误当成正常结束。
EXIT_OK = 0          # 全部成功
EXIT_PARTIAL = 3     # 有失败景（业务正常结束，monitor 不重启）
EXIT_UNSTABLE = 1    # monitor 重启次数超限（仅 monitor 使用）
EXIT_INTERRUPTED = 130


def _now_tag() -> str:
    """一次运行的标识（精确到秒）：日志文件名、monitor 与子进程共用同一個 tag。"""
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def default_h5_base(satellite: str) -> str:
    """默认 H5 基目录：按卫星分桶（``rank_and_noise_h5_s1a`` / ``_s1c`` / ``_s1d``）。"""
    if _H5_BASE_OVERRIDE:
        return _H5_BASE_OVERRIDE
    return os.path.join(DEFAULT_H5_ROOT, f"rank_and_noise_h5_{satellite}")


@dataclass(frozen=True)
class RunConfig:
    """一次下载运行的全部参数。

    Attributes:
        satellite: ``s1a`` / ``s1c`` / ``s1d``（ASF 平台枚举与 dat/景名后缀都由它派生）。
        start: 起始日期（H5 目录与临时目录都用它命名）。
        days: 连续处理多少天。
        h5_base: H5 输出基目录；每次运行写到 ``<h5_base>/<起始日期>_<sat>``。
            None → 按卫星取默认值 ``<DEFAULT_H5_ROOT>/rank_and_noise_h5_<sat>``。
        temp_root: 临时工作区根目录；本次运行写到 ``<temp_root>/pull_cloud_data_<起始日期>_<sat>``。
        window: 同时下载多少个景。
        threads_per_file: 单个 ZIP 的分块下载线程数。
        max_attempts: 单个景的最大尝试次数（含首次）。
        retry_backoff: 重试间隔（秒），按尝试次数线性放大。
        keep_zip_dir: 可选。**默认为 None = 处理完立刻删掉 ZIP 与 dat**；
            显式给出绝对路径时才把完整 ZIP 复制留档（面向开源使用者的可选项）。
        run_tag: 本次运行的时间标识（日志文件名用）；monitor 生成后透传给子进程。
        log_dir: 日志目录（按运行时间命名，不轮转）。
        log_level: 文件日志级别（全量业务日志）。
        term_level: 终端日志级别（默认 WARNING，里程碑行不受它限制）。
        heartbeat_interval: 心跳文件刷新间隔（秒）。
        ui_heartbeat_interval: 终端心跳行间隔（秒）。
        stall_timeout: 进程内停滞阈值（秒）：超过即告警并停止刷新心跳（由 monitor 杀掉重启）。
        retry_rounds: 末轮补跑轮数（0 = 不补跑，失败留给下次运行）。
        retry_round_interval: 首轮补跑前的等待（秒），之后逐轮翻倍。
        breaker_threshold: 连续多少个景网络失败触发熔断。
        breaker_cooldown: 首次冷却时长（秒），之后翻倍。
        breaker_max_cooldown: 冷却时长上限（秒）。
        monitor_stall_timeout: monitor 判死阈值（秒）：心跳文件多久不更新就杀掉重启。
        max_restarts: monitor 最多重启几次子进程。
    """

    satellite: str = "s1c"
    start: date = date.today()
    days: int = 1
    h5_base: str | None = None
    temp_root: str = DEFAULT_TEMP_ROOT
    window: int = DEFAULT_WINDOW
    threads_per_file: int = DEFAULT_THREADS
    max_attempts: int = 3
    retry_backoff: float = 60.0
    keep_zip_dir: str | None = None

    # ── 日志 ──────────────────────────────────────────────────────────
    run_tag: str = field(default_factory=_now_tag)
    log_dir: str = DEFAULT_LOG_DIR
    log_level: str = "INFO"
    term_level: str = "WARNING"

    # ── 心跳 / 容错 ──────────────────────────────────────────────────
    heartbeat_interval: float = 60.0
    ui_heartbeat_interval: float = 300.0
    stall_timeout: float = 420.0
    retry_rounds: int = 2
    retry_round_interval: float = 300.0
    breaker_threshold: int = 5
    breaker_cooldown: float = 300.0
    breaker_max_cooldown: float = 3600.0
    monitor_stall_timeout: float = 600.0
    max_restarts: int = 5

    def __post_init__(self) -> None:
        if self.satellite not in SUPPORTED_SATELLITES:
            raise ValueError(f"satellite 必须是 {SUPPORTED_SATELLITES} 之一，收到 {self.satellite!r}")
        # 未指定基目录时按卫星分桶（frozen dataclass → 用 object.__setattr__ 回填）
        if self.h5_base is None:
            object.__setattr__(self, "h5_base", default_h5_base(self.satellite))
        if self.days < 1:
            raise ValueError(f"days 必须 >= 1，收到 {self.days}")
        if self.window < 1:
            raise ValueError(f"window 必须 >= 1，收到 {self.window}")
        if self.threads_per_file < 1:
            raise ValueError(f"threads_per_file 必须 >= 1，收到 {self.threads_per_file}")
        if self.max_attempts < 1:
            raise ValueError(f"max_attempts 必须 >= 1，收到 {self.max_attempts}")
        if self.keep_zip_dir is not None and not os.path.isabs(self.keep_zip_dir):
            raise ValueError(f"keep_zip_dir 必须是绝对路径（防止误开启），收到 {self.keep_zip_dir!r}")
        for name in ("log_level", "term_level"):
            value = getattr(self, name).upper()
            if value not in LOG_LEVELS:
                raise ValueError(f"{name} 必须是 {LOG_LEVELS} 之一，收到 {value!r}")
        for name, minimum in (("heartbeat_interval", 0.02), ("ui_heartbeat_interval", 0.02),
                              ("stall_timeout", 1.0), ("retry_round_interval", 0.0),
                              ("breaker_cooldown", 0.0), ("monitor_stall_timeout", 1.0)):
            if getattr(self, name) < minimum:
                raise ValueError(f"{name} 必须 >= {minimum}，收到 {getattr(self, name)}")
        for name in ("retry_rounds", "breaker_threshold", "max_restarts"):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} 必须 >= 0，收到 {getattr(self, name)}")

    # ── 派生路径 ───────────────────────────────────────────────────────
    @property
    def dates(self) -> list[date]:
        return [self.start + timedelta(days=i) for i in range(self.days)]

    @property
    def start_tag(self) -> str:
        return f"{self.start:%Y_%m_%d}"

    @property
    def run_dir(self) -> str:
        return os.path.join(self.temp_root, f"pull_cloud_data_{self.start_tag}_{self.satellite}")

    @property
    def zip_dir(self) -> str:
        return os.path.join(self.run_dir, "zips")

    @property
    def dat_dir(self) -> str:
        return os.path.join(self.run_dir, "dats")

    @property
    def h5temp_dir(self) -> str:
        return os.path.join(self.run_dir, "h5temp")

    @property
    def skipped_file(self) -> str:
        return os.path.join(self.run_dir, "skipped.txt")

    @property
    def heartbeat_file(self) -> str:
        """心跳文件：进程内 watchdog 刷新其 mtime，monitor 靠它判活。"""
        return os.path.join(self.run_dir, "heartbeat.json")

    @property
    def log_file(self) -> str:
        """业务全量日志（按运行时间命名，不轮转）。"""
        return os.path.join(self.log_dir, f"fetch_{self.run_tag}_{self.satellite}.log")

    @property
    def monitor_log_file(self) -> str:
        """monitor 自己的事件日志（与业务日志同 tag，便于配对查看）。"""
        return os.path.join(self.log_dir, f"monitor_{self.run_tag}_{self.satellite}.log")

    @property
    def h5_dir(self) -> str:
        return os.path.join(self.h5_base, f"{self.start_tag}_{self.satellite}")

    def h5_path(self, polar: str, swath: str, kind: str) -> str:
        """单个 H5 文件的绝对路径；``kind`` 取 ``rank`` / ``noise``。"""
        suffix = "_noise" if kind == "noise" else ""
        name = f"cloud_rank_data_{polar}_{swath}{suffix}_{self.satellite}.h5"
        return os.path.join(self.h5_dir, name)

    def all_h5_paths(self) -> list[str]:
        return [self.h5_path(pol, swath, kind)
                for kind in ("rank", "noise")
                for pol in POLARIZATIONS
                for swath in SWATHS]

    def prepare_dirs(self) -> None:
        for path in (self.zip_dir, self.dat_dir, self.h5temp_dir, self.h5_dir, self.log_dir):
            os.makedirs(path, exist_ok=True)
        if self.keep_zip_dir:
            os.makedirs(self.keep_zip_dir, exist_ok=True)

    def describe(self) -> str:
        lines = [
            f"卫星            : {self.satellite}",
            f"日期            : {self.dates[0]} ~ {self.dates[-1]}（{self.days} 天）",
            f"极化 / swath    : {'+'.join(POLARIZATIONS)} / {'+'.join(SWATHS)}（固定口径）",
            f"H5 输出目录     : {self.h5_dir}",
            f"临时工作区      : {self.run_dir}",
            f"并发            : 景窗口 {self.window} / 单文件线程 {self.threads_per_file}",
            f"重试            : 最多 {self.max_attempts} 次，间隔 {self.retry_backoff:.0f}s 起",
            f"保留整包 ZIP    : {self.keep_zip_dir or '关闭（处理完立即删除全部下载物）'}",
            f"日志文件        : {self.log_file}",
            f"心跳/停滞       : 每 {self.heartbeat_interval:.0f}s 刷新 / 停滞 {self.stall_timeout:.0f}s 停心跳（monitor {self.monitor_stall_timeout:.0f}s 后重启）",
            f"补跑 / 熔断     : {self.retry_rounds} 轮 / 连续 {self.breaker_threshold} 景失败冷却 {self.breaker_cooldown:.0f}s",
        ]
        return "\n".join(lines)