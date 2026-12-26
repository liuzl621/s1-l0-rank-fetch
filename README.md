# s1-l0-rank-fetch

Sentinel-1A/1C/1D Level-0：**检索 → 整包 ZIP → 解出 dat → 取 rank/noise → 写 H5**。只做下载，不含任何检测。

## 用法

```bash
PYTHONPATH=src python -m s1l0fetch --start 2025-10-01 --days 12   # 默认：monitor 守护（s1c）
PYTHONPATH=src python -m s1l0fetch --satellite s1a --start 2025-10-01 --days 12
PYTHONPATH=src python -m s1l0fetch run --start 2025-10-01 --days 1 # 仅业务进程（调试）
pytest                                                            # 测试
```

下载并发 `--window 12` 景，单 ZIP 内部 `--threads 8` 个 Range 线程。每凑齐 4 景先并行解压+解码，
再由**单线程**写 H5（避免 h5py 并发写）；解码/写入期间本批剩余下载继续在后台进行。

## 产物

```
/data2/liuzhiliang_data/rank_and_noise_h5_s1c/2025_10_01_s1c/
  cloud_rank_data_{vh,vv}_swath{1,2,3}[_noise]_s1c.h5
      <scene>/<sat>-iw-raw-s-<pol>/<swath>/b<chunk>_{rank|noise}
      <scene>.attrs["chunks_summary"]   # 该景完整 chunk 汇总（JSON）
/home/liuzhiliang/src/pulled_data/pull_cloud_data_2025_10_01_s1c/   # 临时：zips/dats/h5temp/heartbeat.json
/home/liuzhiliang/src/s1-l0-rank-fetch/logs/{fetch,monitor}_<运行时间>_s1c.log
```

S1A 同构：目录为 `/data2/liuzhiliang_data/rank_and_noise_h5_s1a/<日期>_s1a/`，文件名带 `_s1a` 后缀；
S1A 大部分景没有 noise chunk，没有时不生成 `_noise` H5，有就照常写入。

路径默认写死在 `config.py`，可覆盖：`--h5-base` / `--temp-root` / `--log-dir`，或环境变量
`S1L0FETCH_H5_ROOT`（基目录，按卫星分桶）/ `S1L0FETCH_TEMP_ROOT` / `S1L0FETCH_LOG_DIR`。

ZIP 与 dat 处理完立即删除，**不做断点续传**；幂等靠 H5 的 `status=stored`，重跑自动跳过已入库的景。

## 容错

| 机制 | 口径 |
|---|---|
| 退出码 | `0` 全成功、`3` 有失败景（正常结束）、其它（含 `1` 崩溃）→ monitor 重启 |
| 心跳 | `heartbeat.json` 每 60s 刷新；420s 无进展则**停止刷新**；monitor 600s 判死，杀掉重启（≤5 次） |
| 重试 | 单景 3 次退避 → 连续 5 景网络失败熔断冷却（300s 起翻倍，上限 3600s）→ 全部日期跑完后再补跑 2 轮 |
| 日志 | 业务全量进文件；终端只留 WARNING + 里程碑（含当天进度与 ETA） |

monitor 与 pipeline 同进程组，monitor 被 Ctrl-C / kill / 机器重启时子进程一并消失。

## 口径（刻意为之，别"顺手修正"）

- 8 packet 且 `Signal Type=ECHO` 的短块是 **S1C/S1D IW3 的 burst 前置碎片**：不算独立 burst；
  取 rank 时并入紧随其后的主块。**S1A 没有碎片**，每个 echo chunk 就是独立 burst，直接取块头 `Rank` 行。
- **下载阶段不做 rank 筛选**：每个 swath 的全部主 echo chunk（碎片、chunk 0 除外）都存；
  不再按奇偶、不再按前一块校准类型筛。
- 每景把 `get_chunks_summary()` 的完整 dict 以 JSON 写进 `<scene>` 属性 `chunks_summary`；
  以后有可靠标准时再基于它筛选。
- rank 行数取 chunk metadata 的 `Rank`（IW1/2/3 = 9/8/10）；前一块是该 burst 的碎片时拼接（要求同 swath、同距离点数）。
- noise = 整块，不切片、不套碎片判据；有 noise chunk 才写，没有就跳过（S1A 大部分景没有）。
- 旧版 H5（没有 `chunks_summary` 属性）会被视为未完成并重新下载。

## 测试

`tests/test_real_dat.py` 需要一份真实 S1C IW RAW dat，默认指向
`/data2/liuzhiliang_data/raw_data/IW/Gibraltar/`（本地解压后的 SAFE 目录），文件不存在时自动跳过；
可用 `S1L0FETCH_REAL_DAT=/path/to/x.dat` 覆盖。仓库里不放数据。