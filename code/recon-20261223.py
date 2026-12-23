#!/usr/bin/env python3
"""
夜间对账脚本 (recon-20261223)
============================
用途：
  云端（Archer VM）每日 19:41 后自动运行，将白天本地全场脉搏 (HF 仓 skyLouis/tick-live-pilot
  的 live/archive 当日全部 json.gz) 与盘后基准数据（通达信日线/分钟线、板块分钟线、HF逐笔聚合）
  进行三层交叉验证（L0完整性 / L1宏观板块 / L2个股量额与主动买卖），输出：
    - recon_report.json（机器可读，供罗盘/置信状态机消费）
    - recon_report.md（人工可读，供每日复盘与Archer归档）

环境变量：
  HF_TOKEN: Hugging Face 访问令牌（读取私有仓 skyLouis/tick-live-pilot 必填；--self-test 无需）

盘后基准数据可插拔格式约定（支持 .csv 或 .parquet，按扩展名自动识别）：
  1. --tdx-daily（通达信日线，必填，用于L0有效标的覆盖 & L1/L2日终量额硬基准）
     必需列: code, volume, amount
     可选列: date, open, high, low, close
     单位默认: volume=手, amount=万元（如基准为股/元，通过 --tdx-vol-scale / --tdx-amt-scale 换算）
  2. --tdx-minute（通达信1分钟或5分钟线，可选，用于L2 5分钟放量Top50重合率 & L1分钟核对）
     必需列: code, ts_bucket, volume, amount
     说明: ts_bucket 为 "HH:MM" 格式（如 "09:35"），若为1分钟线脚本会自动向5分钟桶聚合
  3. --sector-minute（板块指数5分钟基准，可选，用于L1 5分钟板块成交额占比排名 Spearman）
     必需列: code, ts_bucket, amount
     可选列: name, volume, pct_chg
  4. --tick-5m-market（HF逐笔全市场5分钟主买主卖汇总，可选，用于L1主买占比时序相关）
     必需列: ts_bucket, buy_vol, sell_vol
  5. --tick-eod-stock（HF逐笔个股日终/dt_s对齐主买主卖汇总，可选，用于L2主动买卖口径校准）
     必需列: code, buy_vol, sell_vol
     可选列: amount, volume

预登记验收线（默认内置，可通过参数覆盖）：
  - L0 有效沪深个股覆盖率 >= 99.0%
  - L1 日终全市场成交额误差 <= 0.5%
  - L1 5分钟板块成交额占比排名 Spearman >= 0.95
  - L1 全市场主买占比 5分钟时序相关 >= 0.90
  - L2 个股5分钟放量 Top50 重合率 >= 85.0%
  - L2 个股主动买盘占比横截面 Spearman >= 0.80（< 0.70 触发口径漂移告警 DRIFT_ALARM）

示例用法：
  # 1. 自测模式（合成小数据，零外部依赖，离线可跑）
  python3 recon_20261223.py --self-test --out-dir ./recon_selftest_out

  # 2. 云端生产模式（读取 HF 仓 + 本地基准文件）
  export HF_TOKEN="hf_xxx"
  python3 recon_20261223.py \\
      --date 2026-12-23 \\
      --hf-repo skyLouis/tick-live-pilot \\
      --tdx-daily /data/tdx/daily_20261223.parquet \\
      --tdx-minute /data/tdx/min5_20261223.parquet \\
      --sector-minute /data/tdx/sector_min5_20261223.parquet \\
      --tick-5m-market /data/hf_tick/mkt_5m_20261223.parquet \\
      --tick-eod-stock /data/hf_tick/stock_bs_20261223.parquet \\
      --out-dir /data/recon/2026-12-23
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import re
import sys
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd


# =============================================================================
# 常量与预登记验收阈值
# =============================================================================

SCHEMA_VERSION_REPORT = "recon_report.v1"
EXPECTED_PULSE_SCHEMA = "pulse.v2"
DEFAULT_HF_REPO = "skyLouis/tick-live-pilot"

THRESHOLDS = {
    "l0_coverage_min": 0.99,              # 有效沪深标的覆盖率 >= 99%
    "l0_missing_bucket_max": 0.05,        # 分钟桶缺失率 <= 5%
    "l1_eod_amount_err_max": 0.005,       # 日终全市场成交额误差 <= 0.5%
    "l1_sector_spearman_min": 0.95,       # 5分钟板块成交额占比排名 Spearman >= 0.95
    "l1_active_buy_corr_min": 0.90,       # 全市场主买占比 5分钟时序相关 >= 0.90
    "l2_stock_eod_amt_err_max": 0.005,    # 个股日终成交额中位误差 <= 0.5%
    "l2_top50_overlap_min": 0.85,         # 个股5分钟放量 Top50 重合率 >= 85%
    "l2_active_buy_spearman_min": 0.80,   # 个股主动买盘占比横截面 Spearman >= 0.80
    "l2_active_buy_drift_alarm": 0.70,    # < 0.70 触发口径漂移告警
}


@dataclass
class GateResult:
    gate_id: str
    layer: str
    metric_name: str
    value: Optional[float]
    threshold: str
    status: str  # PASS | FAIL | WARN | SKIPPED
    detail: str


# =============================================================================
# 基础工具函数
# =============================================================================

def normalize_code(raw: Any) -> str:
    """将证券代码归一化为 6 位数字字符串（如 'SH600519' / '600519.SH' -> '600519'）。"""
    s = str(raw).strip().upper()
    m = re.search(r"(\d{6})", s)
    return m.group(1) if m else s


def is_hs_stock(code: str) -> bool:
    """判断是否为沪深 A 股（含主板/创业板/科创板，排除北交所 4/8/92 开头及非6位代码）。"""
    c = normalize_code(code)
    if len(c) != 6 or not c.isdigit():
        return False
    return c.startswith(("60", "68", "00", "30"))


def is_bse_stock(code: str) -> bool:
    """判断是否为北交所股票（8xxxxx / 43xxxx / 92xxxx）。"""
    c = normalize_code(code)
    if len(c) != 6 or not c.isdigit():
        return False
    return c.startswith(("8", "43", "92"))


def hhmm_to_5m_bucket(hhmm: str) -> str:
    """
    将 'HH:MM' 向上归入 5 分钟左开右闭桶（A股习惯：09:31~09:35 -> 09:35，13:01~13:05 -> 13:05）。
    支持 'YYYY-MM-DD HH:MM:SS' 或 'HH:MM'。
    """
    s = str(hhmm).strip()
    m = re.search(r"(\d{2}):(\d{2})", s)
    if not m:
        return s
    hh, mm = int(m.group(1)), int(m.group(2))
    total_min = hh * 60 + mm
    if total_min <= 9 * 60 + 30:
        return "09:30"
    # 左开右闭向上取 5 分钟整点
    bucket_min = ((total_min - 1) // 5 + 1) * 5
    return f"{bucket_min // 60:02d}:{bucket_min % 60:02d}"


def expected_trading_minutes() -> List[str]:
    """返回 A 股标准 240 个连续竞价分钟桶：09:31~11:30 与 13:01~15:00。"""
    mins: List[str] = []
    for start_m, end_m in [(9 * 60 + 31, 11 * 60 + 30), (13 * 60 + 1, 15 * 60)]:
        for m in range(start_m, end_m + 1):
            mins.append(f"{m // 60:02d}:{m % 60:02d}")
    return mins


def safe_spearman(x: pd.Series, y: pd.Series) -> Optional[float]:
    """计算 Spearman 秩相关（不强依赖 scipy，直接基于 pandas rank + pearson）。"""
    df = pd.DataFrame({"x": pd.to_numeric(x, errors="coerce"), "y": pd.to_numeric(y, errors="coerce")}).dropna()
    if len(df) < 3:
        return None
    if df["x"].nunique() < 2 or df["y"].nunique() < 2:
        return None
    val = df["x"].rank().corr(df["y"].rank())
    return None if pd.isna(val) else float(val)


def safe_pearson(x: pd.Series, y: pd.Series) -> Optional[float]:
    """计算 Pearson 相关系数。"""
    df = pd.DataFrame({"x": pd.to_numeric(x, errors="coerce"), "y": pd.to_numeric(y, errors="coerce")}).dropna()
    if len(df) < 3:
        return None
    if df["x"].nunique() < 2 or df["y"].nunique() < 2:
        return None
    val = df["x"].corr(df["y"])
    return None if pd.isna(val) else float(val)


def load_table(path: Optional[str]) -> Optional[pd.DataFrame]:
    """可插拔基准表读取器：自动支持 .csv / .csv.gz / .parquet。"""
    if not path:
        return None
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"基准文件不存在: {path}")
    suffix = p.suffix.lower()
    if suffix == ".parquet" or str(p).lower().endswith(".parquet"):
        return pd.read_parquet(p)
    return pd.read_csv(p, dtype={"code": str})


# =============================================================================
# HF 数据拉取与 Pulse v2 解析
# =============================================================================

def download_hf_pulse_files(
    repo_id: str,
    trade_date: str,
    cache_dir: Path,
    hf_token: Optional[str] = None,
) -> List[Path]:
    """
    从 HF 仓 skyLouis/tick-live-pilot 拉取 live/archive 下当日全部 .json.gz 文件。
    兼容两种归档路径：
      - live/archive/YYYY-MM-DD/HHMM.json.gz
      - live/archive/YYYY-MM-DD_HHMM.json.gz
    """
    try:
        from huggingface_hub import HfApi, hf_hub_download
    except ImportError as exc:
        raise RuntimeError(
            "缺少依赖 huggingface_hub，请先安装: pip install huggingface_hub"
        ) from exc

    token = hf_token or os.environ.get("HF_TOKEN")
    if not token:
        raise RuntimeError("未检测到 HF_TOKEN 环境变量，无法访问私有仓 skyLouis/tick-live-pilot")

    api = HfApi(token=token)
    all_files = api.list_repo_files(repo_id=repo_id, repo_type="dataset", token=token)

    date_compact = trade_date.replace("-", "")
    matched = sorted(
        f for f in all_files
        if f.startswith("live/archive/")
        and f.endswith(".json.gz")
        and (trade_date in f or date_compact in f)
    )
    if not matched:
        raise FileNotFoundError(f"在 {repo_id}/live/archive 未找到日期 {trade_date} 的 .json.gz 文件")

    local_paths: List[Path] = []
    cache_dir.mkdir(parents=True, exist_ok=True)
    for rel_path in matched:
        local_file = hf_hub_download(
            repo_id=repo_id,
            repo_type="dataset",
            filename=rel_path,
            token=token,
            local_dir=str(cache_dir),
        )
        local_paths.append(Path(local_file))
    return local_paths


def load_local_pulse_files(pulse_dir: Path) -> List[Path]:
    """从本地目录递归读取全部 .json.gz 快照（用于本地回放或 --self-test）。"""
    files = sorted(pulse_dir.rglob("*.json.gz"))
    if not files:
        raise FileNotFoundError(f"目录 {pulse_dir} 下未找到任何 .json.gz 文件")
    return files


def parse_pulse_snapshots(files: List[Path]) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    解析全部 pulse.v2 json.gz 快照，返回 4 张标准化 DataFrame：
      1. meta_df: 分钟级元信息（bucket, schema_version, scan_ms, stock_count, gator_8643_ok, tq_ok）
      2. stock_df: 个股分钟快照与差分
      3. sector_df: 板块指数原始字段快照
      4. index_df: 主要指数原始字段快照
    """
    meta_records: List[Dict[str, Any]] = []
    stock_records: List[Dict[str, Any]] = []
    sector_records: List[Dict[str, Any]] = []
    index_records: List[Dict[str, Any]] = []

    for fp in files:
        with gzip.open(fp, "rt", encoding="utf-8") as fh:
            payload = json.load(fh)

        bucket = payload.get("bucket")
        if not bucket:
            ts_s = str(payload.get("ts_start", fp.stem))
            m = re.search(r"(\d{2}):?(\d{2})", ts_s)
            bucket = f"{m.group(1)}:{m.group(2)}" if m else fp.stem

        bucket_5m = hhmm_to_5m_bucket(bucket)
        meta_records.append({
            "file": fp.name,
            "bucket": bucket,
            "bucket_5m": bucket_5m,
            "schema_version": payload.get("schema_version", "unknown"),
            "ts_start": payload.get("ts_start"),
            "ts_end": payload.get("ts_end"),
            "scan_ms": float(payload.get("scan_ms", np.nan)),
            "stock_count": int(payload.get("stock_count", len(payload.get("rows", [])))),
            "gator_8643_ok": bool(payload.get("gator_8643_ok", True)),
            "tq_ok": bool(payload.get("tq_ok", True)),
        })

        for r in payload.get("rows", []):
            code = normalize_code(r.get("code", ""))
            stock_records.append({
                "bucket": bucket,
                "bucket_5m": bucket_5m,
                "code": code,
                "dt_s": float(r.get("dt_s", np.nan)),
                "price": float(r.get("price", np.nan)),
                "volume": float(r.get("volume", 0.0)),
                "amount": float(r.get("amount", 0.0)),
                "d_volume": float(r.get("d_volume", 0.0)),
                "d_amount": float(r.get("d_amount", 0.0)),
                "inside": float(r.get("inside", 0.0)),
                "outside": float(r.get("outside", 0.0)),
                "d_inside": float(r.get("d_inside", 0.0)),
                "d_outside": float(r.get("d_outside", 0.0)),
            })

        for s in payload.get("sector_indices", []):
            sector_records.append({
                "bucket": bucket,
                "bucket_5m": bucket_5m,
                "code": str(s.get("code", "")).strip(),
                "name": str(s.get("name", "")).strip(),
                "price": float(s.get("price", np.nan)),
                "pct_chg": float(s.get("pct_chg", np.nan)),
                "volume": float(s.get("volume", 0.0)),
                "amount": float(s.get("amount", 0.0)),
                "d_volume": float(s.get("d_volume", 0.0)),
                "d_amount": float(s.get("d_amount", 0.0)),
                "dt_s": float(s.get("dt_s", np.nan)),
            })

        for idx in payload.get("indices", []):
            index_records.append({
                "bucket": bucket,
                "bucket_5m": bucket_5m,
                "code": str(idx.get("code", "")).strip(),
                "name": str(idx.get("name", "")).strip(),
                "price": float(idx.get("price", np.nan)),
                "pct_chg": float(idx.get("pct_chg", np.nan)),
                "amount": float(idx.get("amount", 0.0)),
                "d_amount": float(idx.get("d_amount", 0.0)),
            })

    meta_df = pd.DataFrame(meta_records).sort_values("bucket").reset_index(drop=True)
    stock_df = pd.DataFrame(stock_records)
    sector_df = pd.DataFrame(sector_records)
    index_df = pd.DataFrame(index_records)
    return meta_df, stock_df, sector_df, index_df


# =============================================================================
# 三层对账核心逻辑（L0 / L1 / L2）
# =============================================================================

def run_l0_reconciliation(
    meta_df: pd.DataFrame,
    stock_df: pd.DataFrame,
    tdx_daily: pd.DataFrame,
    expected_buckets: Optional[List[str]] = None,
) -> Tuple[Dict[str, Any], List[GateResult]]:
    """L0 完整性与时序层对账。"""
    gates: List[GateResult] = []
    exp_list = expected_buckets or expected_trading_minutes()
    got_buckets = set(meta_df["bucket"].astype(str).tolist())
    missing_buckets = sorted(set(exp_list) - got_buckets)
    missing_rate = len(missing_buckets) / max(len(exp_list), 1)

    # 有效沪深交易标的（排除北交所及日成交量为0的停牌票）
    tdx_hs = tdx_daily.copy()
    tdx_hs["code"] = tdx_hs["code"].map(normalize_code)
    tdx_hs = tdx_hs[tdx_hs["code"].map(is_hs_stock) & (tdx_hs["volume"] > 0)]
    bench_codes = set(tdx_hs["code"].unique())

    pulse_codes_all = set(stock_df["code"].unique()) if not stock_df.empty else set()
    pulse_hs_codes = {c for c in pulse_codes_all if is_hs_stock(c)}
    pulse_bse_codes = {c for c in pulse_codes_all if is_bse_stock(c)}
    coverage = len(pulse_hs_codes & bench_codes) / max(len(bench_codes), 1)

    # 差分异常与跨午休异常检查
    neg_diff_rows = int(((stock_df["d_amount"] < -1e-6) | (stock_df["d_volume"] < -1e-6)).sum()) if not stock_df.empty else 0
    lunch_df = stock_df[stock_df["bucket"] == "13:01"] if not stock_df.empty else pd.DataFrame()
    lunch_anom = int(((lunch_df["d_amount"] < -1e-6) | (lunch_df["d_amount"] > lunch_df["amount"] + 1e-6)).sum()) if not lunch_df.empty else 0
    io_exceed_rows = int(((stock_df["inside"] + stock_df["outside"]) > (stock_df["volume"] * 1.05 + 1.0)).sum()) if not stock_df.empty else 0

    scan_ms = meta_df["scan_ms"].dropna()
    scan_stats = {
        "p50_ms": round(float(scan_ms.median()), 1) if len(scan_ms) else None,
        "p95_ms": round(float(scan_ms.quantile(0.95)), 1) if len(scan_ms) else None,
        "max_ms": round(float(scan_ms.max()), 1) if len(scan_ms) else None,
    }
    schema_versions = sorted(meta_df["schema_version"].astype(str).unique().tolist())

    gates.append(GateResult(
        gate_id="L0_COVERAGE",
        layer="L0",
        metric_name="有效沪深标的覆盖率",
        value=round(coverage, 6),
        threshold=f">= {THRESHOLDS['l0_coverage_min']:.2%}",
        status="PASS" if coverage >= THRESHOLDS["l0_coverage_min"] else "FAIL",
        detail=f"脉搏命中 {len(pulse_hs_codes & bench_codes)}/{len(bench_codes)} 只沪深活跃股；含北交所渗入 {len(pulse_bse_codes)} 只",
    ))
    gates.append(GateResult(
        gate_id="L0_BUCKET_MISSING",
        layer="L0",
        metric_name="分钟桶缺失率",
        value=round(missing_rate, 6),
        threshold=f"<= {THRESHOLDS['l0_missing_bucket_max']:.2%}",
        status="PASS" if missing_rate <= THRESHOLDS["l0_missing_bucket_max"] else "FAIL",
        detail=f"实收 {len(got_buckets)}/{len(exp_list)} 桶，缺失 {len(missing_buckets)} 桶",
    ))
    gates.append(GateResult(
        gate_id="L0_DIFF_INTEGRITY",
        layer="L0",
        metric_name="差分负值/跨午休/内外盘超限异常行数",
        value=float(neg_diff_rows + lunch_anom + io_exceed_rows),
        threshold="== 0",
        status="PASS" if (neg_diff_rows + lunch_anom + io_exceed_rows) == 0 else "WARN",
        detail=f"负差分={neg_diff_rows}, 跨午休(13:01)异常={lunch_anom}, 内外盘超总成交量={io_exceed_rows}",
    ))

    summary = {
        "schema_versions_seen": schema_versions,
        "expected_buckets": len(exp_list),
        "received_buckets": len(got_buckets),
        "missing_bucket_count": len(missing_buckets),
        "missing_bucket_sample": missing_buckets[:10],
        "missing_rate": round(missing_rate, 6),
        "benchmark_hs_active_stocks": len(bench_codes),
        "pulse_hs_stocks": len(pulse_hs_codes),
        "pulse_bse_leakage_stocks": len(pulse_bse_codes),
        "coverage_rate": round(coverage, 6),
        "scan_ms": scan_stats,
        "anomalies": {
            "negative_diff_rows": neg_diff_rows,
            "cross_lunch_1301_anomalies": lunch_anom,
            "io_exceed_volume_rows": io_exceed_rows,
        },
    }
    return summary, gates


def run_l1_reconciliation(
    stock_df: pd.DataFrame,
    sector_df: pd.DataFrame,
    tdx_daily: pd.DataFrame,
    sector_minute: Optional[pd.DataFrame],
    tick_5m_market: Optional[pd.DataFrame],
) -> Tuple[Dict[str, Any], List[GateResult]]:
    """L1 宏观与板块资金地图层对账。"""
    gates: List[GateResult] = []

    # 1) 日终全市场（沪深）累计成交额对账
    hs_stock = stock_df[stock_df["code"].map(is_hs_stock)].copy()
    pulse_eod = hs_stock.sort_values("bucket").groupby("code", as_index=False).last()
    pulse_mkt_amt = float(pulse_eod["amount"].sum())

    tdx_hs = tdx_daily.copy()
    tdx_hs["code"] = tdx_hs["code"].map(normalize_code)
    tdx_hs = tdx_hs[tdx_hs["code"].map(is_hs_stock)]
    bench_mkt_amt = float(tdx_hs["amount"].sum())

    eod_amt_err = abs(pulse_mkt_amt - bench_mkt_amt) / max(bench_mkt_amt, 1e-9)
    gates.append(GateResult(
        gate_id="L1_EOD_MKT_AMOUNT_ERR",
        layer="L1",
        metric_name="日终全市场累计成交额相对误差",
        value=round(eod_amt_err, 6),
        threshold=f"<= {THRESHOLDS['l1_eod_amount_err_max']:.2%}",
        status="PASS" if eod_amt_err <= THRESHOLDS["l1_eod_amount_err_max"] else "FAIL",
        detail=f"脉搏={pulse_mkt_amt:.2f}万元 vs 基准={bench_mkt_amt:.2f}万元",
    ))

    # 2) 5分钟板块成交额占比排名 Spearman
    sector_spearman_mean: Optional[float] = None
    sector_spearman_min: Optional[float] = None
    sector_bucket_count = 0
    if sector_minute is not None and not sector_df.empty:
        p_sec = (
            sector_df.groupby(["bucket_5m", "code"], as_index=False)["d_amount"]
            .sum()
            .rename(columns={"d_amount": "pulse_amt"})
        )
        b_sec = sector_minute.copy()
        b_sec["code"] = b_sec["code"].astype(str).str.strip()
        b_sec["bucket_5m"] = b_sec["ts_bucket"].map(hhmm_to_5m_bucket)
        b_sec = b_sec.groupby(["bucket_5m", "code"], as_index=False)["amount"].sum().rename(columns={"amount": "bench_amt"})

        merged_sec = pd.merge(p_sec, b_sec, on=["bucket_5m", "code"], how="inner")
        corrs: List[float] = []
        for _, grp in merged_sec.groupby("bucket_5m"):
            p_share = grp["pulse_amt"] / max(grp["pulse_amt"].sum(), 1e-9)
            b_share = grp["bench_amt"] / max(grp["bench_amt"].sum(), 1e-9)
            r = safe_spearman(p_share, b_share)
            if r is not None:
                corrs.append(r)
        if corrs:
            sector_bucket_count = len(corrs)
            sector_spearman_mean = float(np.mean(corrs))
            sector_spearman_min = float(np.min(corrs))
            gates.append(GateResult(
                gate_id="L1_SECTOR_RANK_SPEARMAN",
                layer="L1",
                metric_name="5分钟板块成交额占比排名Spearman均值",
                value=round(sector_spearman_mean, 6),
                threshold=f">= {THRESHOLDS['l1_sector_spearman_min']:.2f}",
                status="PASS" if sector_spearman_mean >= THRESHOLDS["l1_sector_spearman_min"] else "FAIL",
                detail=f"共对账 {sector_bucket_count} 个5分钟桶，最小Spearman={sector_spearman_min:.4f}",
            ))
        else:
            gates.append(GateResult(
                gate_id="L1_SECTOR_RANK_SPEARMAN",
                layer="L1",
                metric_name="5分钟板块成交额占比排名Spearman均值",
                value=None,
                threshold=f">= {THRESHOLDS['l1_sector_spearman_min']:.2f}",
                status="SKIPPED",
                detail="板块基准与脉搏无足够重叠桶",
            ))
    else:
        gates.append(GateResult(
            gate_id="L1_SECTOR_RANK_SPEARMAN",
            layer="L1",
            metric_name="5分钟板块成交额占比排名Spearman均值",
            value=None,
            threshold=f">= {THRESHOLDS['l1_sector_spearman_min']:.2f}",
            status="SKIPPED",
            detail="未提供 --sector-minute 基准或脉搏无 sector_indices",
        ))

    # 3) 全市场主买占比 5分钟时序相关 vs HF逐笔
    active_buy_corr: Optional[float] = None
    active_buy_bias: Optional[float] = None
    active_buy_buckets = 0
    if tick_5m_market is not None and not hs_stock.empty:
        p_mkt_io = hs_stock.groupby("bucket_5m", as_index=False)[["d_outside", "d_inside"]].sum()
        denom = (p_mkt_io["d_outside"] + p_mkt_io["d_inside"]).replace(0, np.nan)
        p_mkt_io["pulse_buy_ratio"] = p_mkt_io["d_outside"] / denom

        b_io = tick_5m_market.copy()
        b_io["bucket_5m"] = b_io["ts_bucket"].map(hhmm_to_5m_bucket)
        b_io = b_io.groupby("bucket_5m", as_index=False)[["buy_vol", "sell_vol"]].sum()
        b_denom = (b_io["buy_vol"] + b_io["sell_vol"]).replace(0, np.nan)
        b_io["tick_buy_ratio"] = b_io["buy_vol"] / b_denom

        m_io = pd.merge(p_mkt_io, b_io, on="bucket_5m", how="inner").dropna(subset=["pulse_buy_ratio", "tick_buy_ratio"])
        active_buy_buckets = len(m_io)
        active_buy_corr = safe_pearson(m_io["pulse_buy_ratio"], m_io["tick_buy_ratio"])
        if len(m_io) > 0:
            active_buy_bias = float((m_io["pulse_buy_ratio"] - m_io["tick_buy_ratio"]).median())

        if active_buy_corr is not None:
            gates.append(GateResult(
                gate_id="L1_ACTIVE_BUY_TS_CORR",
                layer="L1",
                metric_name="全市场5分钟主买占比时序相关",
                value=round(active_buy_corr, 6),
                threshold=f">= {THRESHOLDS['l1_active_buy_corr_min']:.2f}",
                status="PASS" if active_buy_corr >= THRESHOLDS["l1_active_buy_corr_min"] else "FAIL",
                detail=f"对账 {active_buy_buckets} 个5分钟桶；中位口径偏移(脉搏-逐笔)={active_buy_bias:+.4f}",
            ))
        else:
            gates.append(GateResult(
                gate_id="L1_ACTIVE_BUY_TS_CORR",
                layer="L1",
                metric_name="全市场5分钟主买占比时序相关",
                value=None,
                threshold=f">= {THRESHOLDS['l1_active_buy_corr_min']:.2f}",
                status="SKIPPED",
                detail="有效重叠5分钟桶不足3个",
            ))
    else:
        gates.append(GateResult(
            gate_id="L1_ACTIVE_BUY_TS_CORR",
            layer="L1",
            metric_name="全市场5分钟主买占比时序相关",
            value=None,
            threshold=f">= {THRESHOLDS['l1_active_buy_corr_min']:.2f}",
            status="SKIPPED",
            detail="未提供 --tick-5m-market 基准",
        ))

    summary = {
        "pulse_eod_mkt_amount_wan": round(pulse_mkt_amt, 2),
        "bench_eod_mkt_amount_wan": round(bench_mkt_amt, 2),
        "eod_mkt_amount_rel_err": round(eod_amt_err, 6),
        "sector_5m_buckets_checked": sector_bucket_count,
        "sector_5m_spearman_mean": round(sector_spearman_mean, 6) if sector_spearman_mean is not None else None,
        "sector_5m_spearman_min": round(sector_spearman_min, 6) if sector_spearman_min is not None else None,
        "market_active_buy_5m_buckets": active_buy_buckets,
        "market_active_buy_ts_corr": round(active_buy_corr, 6) if active_buy_corr is not None else None,
        "market_active_buy_median_bias": round(active_buy_bias, 6) if active_buy_bias is not None else None,
    }
    return summary, gates


def run_l2_reconciliation(
    stock_df: pd.DataFrame,
    tdx_daily: pd.DataFrame,
    tdx_minute: Optional[pd.DataFrame],
    tick_eod_stock: Optional[pd.DataFrame],
) -> Tuple[Dict[str, Any], List[GateResult]]:
    """L2 个股量额、5分钟放量Top50重合与主动买卖口径校准。"""
    gates: List[GateResult] = []
    hs_stock = stock_df[stock_df["code"].map(is_hs_stock)].copy()
    pulse_eod = hs_stock.sort_values("bucket").groupby("code", as_index=False).last()

    tdx_hs = tdx_daily.copy()
    tdx_hs["code"] = tdx_hs["code"].map(normalize_code)
    tdx_hs = tdx_hs[tdx_hs["code"].map(is_hs_stock) & (tdx_hs["amount"] > 0)]

    m_eod = pd.merge(
        pulse_eod[["code", "amount", "volume", "inside", "outside"]],
        tdx_hs[["code", "amount", "volume"]].rename(columns={"amount": "bench_amount", "volume": "bench_volume"}),
        on="code",
        how="inner",
    )
    m_eod["amt_rel_err"] = (m_eod["amount"] - m_eod["bench_amount"]).abs() / m_eod["bench_amount"].clip(lower=1e-9)
    m_eod["vol_rel_err"] = (m_eod["volume"] - m_eod["bench_volume"]).abs() / m_eod["bench_volume"].clip(lower=1e-9)

    med_amt_err = float(m_eod["amt_rel_err"].median()) if len(m_eod) else 1.0
    p95_amt_err = float(m_eod["amt_rel_err"].quantile(0.95)) if len(m_eod) else 1.0
    within_half_pct = float((m_eod["amt_rel_err"] <= 0.005).mean()) if len(m_eod) else 0.0
    worst_outliers = (
        m_eod.sort_values("amt_rel_err", ascending=False)
        .head(5)[["code", "amount", "bench_amount", "amt_rel_err"]]
        .to_dict(orient="records")
    )

    gates.append(GateResult(
        gate_id="L2_STOCK_EOD_AMT_ERR",
        layer="L2",
        metric_name="个股日终成交额中位相对误差",
        value=round(med_amt_err, 6),
        threshold=f"<= {THRESHOLDS['l2_stock_eod_amt_err_max']:.2%}",
        status="PASS" if med_amt_err <= THRESHOLDS["l2_stock_eod_amt_err_max"] else "FAIL",
        detail=f"对账 {len(m_eod)} 只股；P95误差={p95_amt_err:.2%}；误差<=0.5%占比={within_half_pct:.2%}",
    ))

    # 2) 个股5分钟放量 Top50 重合率
    top50_overlap_mean: Optional[float] = None
    top50_overlap_min: Optional[float] = None
    top50_buckets = 0
    if tdx_minute is not None and not hs_stock.empty:
        p_5m = hs_stock.groupby(["bucket_5m", "code"], as_index=False)["d_amount"].sum().rename(columns={"d_amount": "pulse_amt"})
        b_5m = tdx_minute.copy()
        b_5m["code"] = b_5m["code"].map(normalize_code)
        b_5m = b_5m[b_5m["code"].map(is_hs_stock)]
        b_5m["bucket_5m"] = b_5m["ts_bucket"].map(hhmm_to_5m_bucket)
        b_5m = b_5m.groupby(["bucket_5m", "code"], as_index=False)["amount"].sum().rename(columns={"amount": "bench_amt"})

        common_buckets = sorted(set(p_5m["bucket_5m"]) & set(b_5m["bucket_5m"]))
        overlaps: List[float] = []
        for bkt in common_buckets:
            p_sub = p_5m[p_5m["bucket_5m"] == bkt]
            b_sub = b_5m[b_5m["bucket_5m"] == bkt]
            k = min(50, len(p_sub), len(b_sub))
            if k < 5:
                continue
            p_top = set(p_sub.nlargest(k, "pulse_amt")["code"])
            b_top = set(b_sub.nlargest(k, "bench_amt")["code"])
            overlaps.append(len(p_top & b_top) / k)

        if overlaps:
            top50_buckets = len(overlaps)
            top50_overlap_mean = float(np.mean(overlaps))
            top50_overlap_min = float(np.min(overlaps))
            gates.append(GateResult(
                gate_id="L2_TOP50_OVERLAP",
                layer="L2",
                metric_name="个股5分钟放量Top50重合率均值",
                value=round(top50_overlap_mean, 6),
                threshold=f">= {THRESHOLDS['l2_top50_overlap_min']:.2%}",
                status="PASS" if top50_overlap_mean >= THRESHOLDS["l2_top50_overlap_min"] else "FAIL",
                detail=f"对账 {top50_buckets} 个5分钟桶，最小重合率={top50_overlap_min:.2%}",
            ))
        else:
            gates.append(GateResult(
                gate_id="L2_TOP50_OVERLAP",
                layer="L2",
                metric_name="个股5分钟放量Top50重合率均值",
                value=None,
                threshold=f">= {THRESHOLDS['l2_top50_overlap_min']:.2%}",
                status="SKIPPED",
                detail="脉搏与通达信分钟基准无足够重叠5分钟桶",
            ))
    else:
        gates.append(GateResult(
            gate_id="L2_TOP50_OVERLAP",
            layer="L2",
            metric_name="个股5分钟放量Top50重合率均值",
            value=None,
            threshold=f">= {THRESHOLDS['l2_top50_overlap_min']:.2%}",
            status="SKIPPED",
            detail="未提供 --tdx-minute 基准",
        ))

    # 3) 个股主动买盘占比横截面校准（区分口径差 vs 真错误）
    bs_spearman: Optional[float] = None
    bs_median_bias: Optional[float] = None
    bs_iqr_bias: Optional[float] = None
    bs_diagnosis = "SKIPPED"
    if tick_eod_stock is not None and not pulse_eod.empty:
        p_bs = pulse_eod[["code", "inside", "outside"]].copy()
        p_bs["pulse_buy_ratio"] = p_bs["outside"] / (p_bs["outside"] + p_bs["inside"]).replace(0, np.nan)

        b_bs = tick_eod_stock.copy()
        b_bs["code"] = b_bs["code"].map(normalize_code)
        b_bs["tick_buy_ratio"] = b_bs["buy_vol"] / (b_bs["buy_vol"] + b_bs["sell_vol"]).replace(0, np.nan)

        m_bs = pd.merge(p_bs, b_bs[["code", "tick_buy_ratio"]], on="code", how="inner").dropna()
        bs_spearman = safe_spearman(m_bs["pulse_buy_ratio"], m_bs["tick_buy_ratio"])
        if len(m_bs) > 0:
            diff_s = m_bs["pulse_buy_ratio"] - m_bs["tick_buy_ratio"]
            bs_median_bias = float(diff_s.median())
            bs_iqr_bias = float(diff_s.quantile(0.75) - diff_s.quantile(0.25))

        if bs_spearman is None:
            status = "SKIPPED"
            bs_diagnosis = "有效重叠样本不足"
        elif bs_spearman < 0:
            status = "FAIL"
            bs_diagnosis = "TRUE_ERROR: 主动买卖方向疑似反号（Spearman < 0）"
        elif bs_spearman < THRESHOLDS["l2_active_buy_drift_alarm"]:
            status = "FAIL"
            bs_diagnosis = "DRIFT_ALARM: 口径漂移或字段错位（Spearman < 0.70）"
        elif bs_spearman < THRESHOLDS["l2_active_buy_spearman_min"]:
            status = "WARN"
            bs_diagnosis = "WATCH: 相关性低于 0.80 验收线，建议核查 dt_s 与集合竞价归类"
        else:
            status = "PASS"
            bs_diagnosis = (
                f"OK_CALIBRATED: 方向高度一致（稳定口径偏移 {bs_median_bias:+.4f}, IQR={bs_iqr_bias:.4f}）"
            )

        gates.append(GateResult(
            gate_id="L2_ACTIVE_BUY_SPEARMAN",
            layer="L2",
            metric_name="个股主买占比横截面Spearman（口径校准）",
            value=round(bs_spearman, 6) if bs_spearman is not None else None,
            threshold=f">= {THRESHOLDS['l2_active_buy_spearman_min']:.2f} (告警<{THRESHOLDS['l2_active_buy_drift_alarm']:.2f})",
            status=status,
            detail=bs_diagnosis,
        ))
    else:
        gates.append(GateResult(
            gate_id="L2_ACTIVE_BUY_SPEARMAN",
            layer="L2",
            metric_name="个股主买占比横截面Spearman（口径校准）",
            value=None,
            threshold=f">= {THRESHOLDS['l2_active_buy_spearman_min']:.2f}",
            status="SKIPPED",
            detail="未提供 --tick-eod-stock 基准",
        ))

    summary = {
        "matched_stocks": int(len(m_eod)),
        "eod_amt_median_rel_err": round(med_amt_err, 6),
        "eod_amt_p95_rel_err": round(p95_amt_err, 6),
        "eod_amt_within_0_5pct_share": round(within_half_pct, 6),
        "worst_5_amt_outliers": worst_outliers,
        "top50_5m_buckets_checked": top50_buckets,
        "top50_5m_overlap_mean": round(top50_overlap_mean, 6) if top50_overlap_mean is not None else None,
        "top50_5m_overlap_min": round(top50_overlap_min, 6) if top50_overlap_min is not None else None,
        "active_buy_calibration": {
            "cross_sectional_spearman": round(bs_spearman, 6) if bs_spearman is not None else None,
            "median_bias_pulse_minus_tick": round(bs_median_bias, 6) if bs_median_bias is not None else None,
            "iqr_bias": round(bs_iqr_bias, 6) if bs_iqr_bias is not None else None,
            "diagnosis": bs_diagnosis,
        },
    }
    return summary, gates


# =============================================================================
# 报告渲染（JSON + Markdown）
# =============================================================================

def compute_overall_status(gates: List[GateResult]) -> str:
    statuses = {g.status for g in gates}
    if "FAIL" in statuses:
        return "FAIL"
    if "WARN" in statuses:
        return "WARN"
    return "PASS"


def render_markdown_report(report: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append(f"# 夜间对账报告（{report['trade_date']}）")
    lines.append("")
    lines.append(f"- **综合判定**: `{report['overall_status']}`")
    lines.append(f"- **生成时间 (UTC)**: {report['generated_at_utc']}")
    lines.append(f"- **脉搏数据源**: `{report['source']}`")
    lines.append(f"- **Schema版本**: `{report['schema_version']}`")
    lines.append("")
    lines.append("## 1. 预登记验收线判定总览")
    lines.append("")
    lines.append("| 层级 | 门禁ID | 指标 | 实测值 | 验收线 | 状态 | 说明 |")
    lines.append("| :--- | :--- | :--- | :--- | :--- | :--- | :--- |")
    for g in report["gates"]:
        val_str = "N/A" if g["value"] is None else f"{g['value']:.4f}"
        lines.append(
            f"| {g['layer']} | `{g['gate_id']}` | {g['metric_name']} | {val_str} | {g['threshold']} | **{g['status']}** | {g['detail']} |"
        )

    l0 = report["L0_completeness"]
    l1 = report["L1_macro_sector"]
    l2 = report["L2_stock_level"]

    lines.append("")
    lines.append("## 2. L0 完整性与时序诊断")
    lines.append(f"- 分钟桶: 实收 {l0['received_buckets']}/{l0['expected_buckets']}（缺失率 {l0['missing_rate']:.2%}）")
    lines.append(f"- 覆盖度: 沪深活跃股 {l0['pulse_hs_stocks']}/{l0['benchmark_hs_active_stocks']}（覆盖率 {l0['coverage_rate']:.2%}）；北交所渗入 {l0['pulse_bse_leakage_stocks']} 只")
    lines.append(f"- 扫描耗时: P50={l0['scan_ms']['p50_ms']}ms / P95={l0['scan_ms']['p95_ms']}ms / Max={l0['scan_ms']['max_ms']}ms")
    lines.append(
        f"- 差分完整性异常: 负差分={l0['anomalies']['negative_diff_rows']}, "
        f"跨午休(13:01)异常={l0['anomalies']['cross_lunch_1301_anomalies']}, "
        f"内外盘超总成交量={l0['anomalies']['io_exceed_volume_rows']}"
    )

    lines.append("")
    lines.append("## 3. L1 宏观与板块资金地图")
    lines.append(
        f"- 日终沪深总成交额: 脉搏 {l1['pulse_eod_mkt_amount_wan']:.2f} 万元 vs 基准 {l1['bench_eod_mkt_amount_wan']:.2f} 万元 "
        f"（相对误差 {l1['eod_mkt_amount_rel_err']:.4%}）"
    )
    lines.append(
        f"- 5分钟板块成交额占比排名 Spearman: 均值={l1['sector_5m_spearman_mean']} / 最小={l1['sector_5m_spearman_min']} "
        f"（共 {l1['sector_5m_buckets_checked']} 桶）"
    )
    lines.append(
        f"- 全市场5分钟主买占比时序相关: corr={l1['market_active_buy_ts_corr']} / 中位偏移={l1['market_active_buy_median_bias']} "
        f"（共 {l1['market_active_buy_5m_buckets']} 桶）"
    )

    lines.append("")
    lines.append("## 4. L2 个股量额与主动买卖校准")
    lines.append(
        f"- 个股日终成交额: 对账 {l2['matched_stocks']} 只；中位误差={l2['eod_amt_median_rel_err']:.4%}，"
        f"P95误差={l2['eod_amt_p95_rel_err']:.4%}，误差<=0.5%占比={l2['eod_amt_within_0_5pct_share']:.2%}"
    )
    lines.append(
        f"- 5分钟放量 Top50 重合率: 均值={l2['top50_5m_overlap_mean']} / 最小={l2['top50_5m_overlap_min']} "
        f"（共 {l2['top50_5m_buckets_checked']} 桶）"
    )
    cal = l2["active_buy_calibration"]
    lines.append(
        f"- 主动买卖口径校准: 横截面 Spearman={cal['cross_sectional_spearman']}, "
        f"中位偏移(脉搏-逐笔)={cal['median_bias_pulse_minus_tick']}, IQR={cal['iqr_bias']} -> {cal['diagnosis']}"
    )

    if l2["worst_5_amt_outliers"]:
        lines.append("")
        lines.append("### 误差最大的前5只个股（排查用）")
        lines.append("| 代码 | 脉搏日终额(万) | 基准日终额(万) | 相对误差 |")
        lines.append("| :--- | :--- | :--- | :--- |")
        for o in l2["worst_5_amt_outliers"]:
            lines.append(f"| `{o['code']}` | {o['amount']:.2f} | {o['bench_amount']:.2f} | {o['amt_rel_err']:.4%} |")

    return "\n".join(lines) + "\n"


# =============================================================================
# 合成小数据自测模式 (--self-test)
# =============================================================================

def run_self_test(out_dir: Path) -> int:
    """
    生成一套高度仿真的小规模合成数据并跑完三层对账全流程：
      - 120 只沪深股票 + 2 只北交所渗入测试票
      - 20 个板块指数 + 3 个主要指数
      - 30 个交易分钟（11:16~11:30 与 13:01~13:15，专门覆盖跨午休 11:30->13:01 差分逻辑）
      - 模拟 0~44 秒 dt_s 偏移、TQ 外盘 vs 逐笔 bs_flag 的稳定系统口径偏移 (+0.03)
    """
    rng = np.random.default_rng(20261223)
    trade_date = "2026-12-23"
    test_buckets = [f"11:{m:02d}" for m in range(16, 31)] + [f"13:{m:02d}" for m in range(1, 16)]

    hs_codes = [f"60{i:04d}" for i in range(60)] + [f"00{i:04d}" for i in range(40)] + [f"30{i:04d}" for i in range(20)]
    bse_codes = ["830001", "920002"]
    all_codes = hs_codes + bse_codes
    sector_codes = [f"880{i:03d}" for i in range(20)]

    # 设定基础流动性权重，确保 Top50 放量有明显层次
    stock_liq = {c: float(rng.lognormal(mean=4.0, sigma=1.1)) for c in all_codes}
    stock_buy_pref = {c: float(rng.uniform(0.30, 0.70)) for c in all_codes}
    sector_liq = {s: float(rng.lognormal(mean=7.0, sigma=0.9)) for s in sector_codes}

    with tempfile.TemporaryDirectory(prefix="recon_selftest_") as tmp:
        tmp_path = Path(tmp)
        pulse_dir = tmp_path / "pulse_archive"
        pulse_dir.mkdir(parents=True, exist_ok=True)

        cum_amt = {c: 0.0 for c in all_codes}
        cum_vol = {c: 0.0 for c in all_codes}
        cum_in = {c: 0.0 for c in all_codes}
        cum_out = {c: 0.0 for c in all_codes}
        sec_cum_amt = {s: 0.0 for s in sector_codes}

        tdx_min_rows: List[Dict[str, Any]] = []
        sec_min_rows: List[Dict[str, Any]] = []
        tick_5m_mkt_acc: Dict[str, List[float]] = {}
        tick_eod_acc: Dict[str, List[float]] = {c: [0.0, 0.0] for c in hs_codes}

        for b_idx, bkt in enumerate(test_buckets):
            bkt_5m = hhmm_to_5m_bucket(bkt)
            mkt_wave = 0.50 + 0.12 * math.sin(b_idx / 4.0)  # 市场整体主买节奏波动

            rows = []
            for s_idx, c in enumerate(all_codes):
                dt_s = int((s_idx / len(all_codes)) * 44)
                true_d_amt = stock_liq[c] * float(rng.uniform(0.6, 1.5))
                true_d_vol = true_d_amt * 10.0  # 简化换算：1万元约10手
                true_buy_ratio = float(np.clip(0.5 * stock_buy_pref[c] + 0.5 * mkt_wave + rng.normal(0, 0.02), 0.10, 0.90))
                true_buy_v = true_d_vol * true_buy_ratio
                true_sell_v = true_d_vol - true_buy_v

                # 模拟脉搏与基准的极小观测噪声（<0.15%）以及外盘相对逐笔的稳定系统口径偏移 (+0.03)
                p_d_amt = true_d_amt * float(rng.normal(1.0, 0.001))
                p_d_vol = true_d_vol * float(rng.normal(1.0, 0.001))
                p_buy_ratio = float(np.clip(true_buy_ratio + 0.03 + rng.normal(0, 0.015), 0.05, 0.95))
                p_d_out = p_d_vol * p_buy_ratio
                p_d_in = p_d_vol - p_d_out

                cum_amt[c] += p_d_amt
                cum_vol[c] += p_d_vol
                cum_out[c] += p_d_out
                cum_in[c] += p_d_in

                rows.append({
                    "code": c,
                    "dt_s": dt_s,
                    "price": round(10.0 + (s_idx % 20) * 0.5, 2),
                    "volume": round(cum_vol[c], 2),
                    "amount": round(cum_amt[c], 4),
                    "d_volume": round(p_d_vol, 2),
                    "d_amount": round(p_d_amt, 4),
                    "inside": round(cum_in[c], 2),
                    "outside": round(cum_out[c], 2),
                    "d_inside": round(p_d_in, 2),
                    "d_outside": round(p_d_out, 2),
                })

                if c in tick_eod_acc:
                    tdx_min_rows.append({
                        "code": c,
                        "ts_bucket": bkt,
                        "volume": round(true_d_vol, 2),
                        "amount": round(true_d_amt, 4),
                    })
                    tick_eod_acc[c][0] += true_buy_v
                    tick_eod_acc[c][1] += true_sell_v
                    acc = tick_5m_mkt_acc.setdefault(bkt_5m, [0.0, 0.0])
                    acc[0] += true_buy_v
                    acc[1] += true_sell_v

            sec_rows = []
            for s in sector_codes:
                true_s_amt = sector_liq[s] * float(rng.uniform(0.7, 1.4))
                p_s_amt = true_s_amt * float(rng.normal(1.0, 0.004))
                sec_cum_amt[s] += p_s_amt
                sec_rows.append({
                    "code": s,
                    "name": f"板块{s[-2:]}",
                    "price": 1000.0,
                    "pct_chg": round(float(rng.normal(0.5, 1.2)), 2),
                    "volume": round(sec_cum_amt[s] * 8.0, 2),
                    "amount": round(sec_cum_amt[s], 4),
                    "d_volume": round(p_s_amt * 8.0, 2),
                    "d_amount": round(p_s_amt, 4),
                    "dt_s": 44,
                })
                sec_min_rows.append({
                    "code": s,
                    "ts_bucket": bkt,
                    "amount": round(true_s_amt, 4),
                })

            payload = {
                "schema_version": EXPECTED_PULSE_SCHEMA,
                "bucket": bkt,
                "ts_start": f"{trade_date}T{bkt}:00+08:00",
                "ts_end": f"{trade_date}T{bkt}:44+08:00",
                "scan_ms": int(rng.integers(41000, 45500)),
                "stock_count": len(rows),
                "gator_8643_ok": True,
                "tq_ok": True,
                "indices": [
                    {"code": "000001", "name": "上证指数", "price": 3350.0, "pct_chg": 0.42, "amount": 100000.0, "d_amount": 3000.0}
                ],
                "sector_indices": sec_rows,
                "rows": rows,
            }
            out_gz = pulse_dir / f"{bkt.replace(':', '')}.json.gz"
            with gzip.open(out_gz, "wt", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False)

        tdx_min_df = pd.DataFrame(tdx_min_rows)
        tdx_daily_df = tdx_min_df.groupby("code", as_index=False)[["volume", "amount"]].sum()
        sec_min_df = pd.DataFrame(sec_min_rows)
        tick_5m_df = pd.DataFrame([
            {"ts_bucket": k, "buy_vol": v[0], "sell_vol": v[1]} for k, v in sorted(tick_5m_mkt_acc.items())
        ])
        tick_eod_df = pd.DataFrame([
            {"code": c, "buy_vol": v[0], "sell_vol": v[1]} for c, v in tick_eod_acc.items()
        ])

        meta_df, stock_df, sector_df, _ = parse_pulse_snapshots(load_local_pulse_files(pulse_dir))
        l0_sum, l0_gates = run_l0_reconciliation(meta_df, stock_df, tdx_daily_df, expected_buckets=test_buckets)
        l1_sum, l1_gates = run_l1_reconciliation(stock_df, sector_df, tdx_daily_df, sec_min_df, tick_5m_df)
        l2_sum, l2_gates = run_l2_reconciliation(stock_df, tdx_daily_df, tdx_min_df, tick_eod_df)

        all_gates = l0_gates + l1_gates + l2_gates
        report = {
            "schema_version": SCHEMA_VERSION_REPORT,
            "trade_date": trade_date,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": "SELF_TEST_SYNTHETIC",
            "overall_status": compute_overall_status(all_gates),
            "gates": [asdict(g) for g in all_gates],
            "L0_completeness": l0_sum,
            "L1_macro_sector": l1_sum,
            "L2_stock_level": l2_sum,
        }

        out_dir.mkdir(parents=True, exist_ok=True)
        json_path = out_dir / "recon_report.json"
        md_path = out_dir / "recon_report.md"
        json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(render_markdown_report(report), encoding="utf-8")

        print(f"[SELF-TEST] overall_status = {report['overall_status']}")
        for g in all_gates:
            print(f"  - [{g.status}] {g.gate_id}: {g.value} ({g.threshold}) | {g.detail}")
        print(f"[SELF-TEST] 输出文件: {json_path} , {md_path}")

        if report["overall_status"] != "PASS":
            print("[SELF-TEST] 失败：合成健康数据未全部 PASS！", file=sys.stderr)
            return 1
        return 0


# =============================================================================
# CLI 入口
# =============================================================================

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="A股全场脉搏夜间三层对账脚本 (recon-20261223)")
    p.add_argument("--self-test", action="store_true", help="使用合成小数据运行全链路自测（无需 HF_TOKEN）")
    p.add_argument("--date", default=datetime.now().strftime("%Y-%m-%d"), help="交易日 YYYY-MM-DD")
    p.add_argument("--hf-repo", default=DEFAULT_HF_REPO, help="HF 仓 ID（默认 skyLouis/tick-live-pilot）")
    p.add_argument("--local-pulse-dir", default=None, help="本地脉搏 json.gz 目录（指定时跳过 HF 下载）")
    p.add_argument("--tdx-daily", default=None, help="通达信日线 CSV/Parquet 路径（必填，非 self-test 时）")
    p.add_argument("--tdx-minute", default=None, help="通达信分钟线 CSV/Parquet 路径（可选）")
    p.add_argument("--sector-minute", default=None, help="板块分钟线 CSV/Parquet 路径（可选）")
    p.add_argument("--tick-5m-market", default=None, help="HF逐笔全市场5分钟主买主卖 CSV/Parquet 路径（可选）")
    p.add_argument("--tick-eod-stock", default=None, help="HF逐笔个股主买主卖 CSV/Parquet 路径（可选）")
    p.add_argument("--tdx-vol-scale", type=float, default=1.0, help="通达信基准成交量乘数（若为股则传 0.01 转为手）")
    p.add_argument("--tdx-amt-scale", type=float, default=1.0, help="通达信基准成交额乘数（若为元则传 0.0001 转为万元）")
    p.add_argument("--out-dir", default="./recon_out", help="输出目录（生成 recon_report.json 与 recon_report.md）")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    out_dir = Path(args.out_dir)

    if args.self_test:
        return run_self_test(out_dir)

    if not args.tdx_daily:
        print("错误：非 --self-test 模式必须通过 --tdx-daily 传入通达信日线基准文件路径。", file=sys.stderr)
        return 2

    # 1. 加载基准数据并统一单位（手 / 万元）
    tdx_daily = load_table(args.tdx_daily)
    assert tdx_daily is not None
    tdx_daily["volume"] = pd.to_numeric(tdx_daily["volume"], errors="coerce").fillna(0.0) * args.tdx_vol_scale
    tdx_daily["amount"] = pd.to_numeric(tdx_daily["amount"], errors="coerce").fillna(0.0) * args.tdx_amt_scale

    tdx_minute = load_table(args.tdx_minute)
    if tdx_minute is not None:
        tdx_minute["volume"] = pd.to_numeric(tdx_minute["volume"], errors="coerce").fillna(0.0) * args.tdx_vol_scale
        tdx_minute["amount"] = pd.to_numeric(tdx_minute["amount"], errors="coerce").fillna(0.0) * args.tdx_amt_scale

    sector_minute = load_table(args.sector_minute)
    if sector_minute is not None:
        sector_minute["amount"] = pd.to_numeric(sector_minute["amount"], errors="coerce").fillna(0.0) * args.tdx_amt_scale

    tick_5m_market = load_table(args.tick_5m_market)
    tick_eod_stock = load_table(args.tick_eod_stock)

    # 2. 拉取或读取脉搏快照
    if args.local_pulse_dir:
        pulse_files = load_local_pulse_files(Path(args.local_pulse_dir))
        source_label = f"local:{args.local_pulse_dir}"
    else:
        cache_dir = out_dir / "_hf_cache"
        pulse_files = download_hf_pulse_files(args.hf_repo, args.date, cache_dir)
        source_label = f"hf:{args.hf_repo}/live/archive ({args.date})"

    meta_df, stock_df, sector_df, _ = parse_pulse_snapshots(pulse_files)

    # 3. 执行三层对账
    l0_sum, l0_gates = run_l0_reconciliation(meta_df, stock_df, tdx_daily)
    l1_sum, l1_gates = run_l1_reconciliation(stock_df, sector_df, tdx_daily, sector_minute, tick_5m_market)
    l2_sum, l2_gates = run_l2_reconciliation(stock_df, tdx_daily, tdx_minute, tick_eod_stock)

    all_gates = l0_gates + l1_gates + l2_gates
    report = {
        "schema_version": SCHEMA_VERSION_REPORT,
        "trade_date": args.date,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": source_label,
        "overall_status": compute_overall_status(all_gates),
        "gates": [asdict(g) for g in all_gates],
        "L0_completeness": l0_sum,
        "L1_macro_sector": l1_sum,
        "L2_stock_level": l2_sum,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "recon_report.json"
    md_path = out_dir / "recon_report.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(render_markdown_report(report), encoding="utf-8")

    print(f"[RECON] {args.date} 完成，overall_status = {report['overall_status']}")
    print(f"[RECON] JSON: {json_path}")
    print(f"[RECON] MD  : {md_path}")
    return 0 if report["overall_status"] != "FAIL" else 1


if __name__ == "__main__":
    sys.exit(main())
