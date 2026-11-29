import json, os, urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import numpy as np
import pandas as pd
import modal
app = modal.App("rupaiyya-prod-scanner")
IST = ZoneInfo("Asia/Kolkata")
FAPI_BASE = "https://fapi.binance.com"
UNIVERSE_51 = ["1000BONKUSDT","1000PEPEUSDT","1000SHIBUSDT","AAVEUSDT","ADAUSDT","APEUSDT","APTUSDT","ARBUSDT","ATOMUSDT","AVAXUSDT","BCHUSDT","BNBUSDT","BTCUSDT","CRVUSDT","DOGEUSDT","DOTUSDT","DYDXUSDT","ENAUSDT","ETCUSDT","ETHFIUSDT","ETHUSDT","FETUSDT","FILUSDT","GALAUSDT","HBARUSDT","INJUSDT","JUPUSDT","LDOUSDT","LINKUSDT","LTCUSDT","NEARUSDT","ONDOUSDT","OPUSDT","ORDIUSDT","PENDLEUSDT","RENDERUSDT","SANDUSDT","SEIUSDT","SKYUSDT","SOLUSDT","SONICUSDT","STXUSDT","SUIUSDT","TAOUSDT","TIAUSDT","TRXUSDT","UNIUSDT","WIFUSDT","WLDUSDT","XLMUSDT","XRPUSDT"]
SETUPS = [
  {
    "rank": 1,
    "setup_id": "S01_IND_RSI_ADX_12_15",
    "family": "IND_RSI_ADX",
    "L": 12,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.5,
    "stop_bars": 3,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 2,
    "setup_id": "S02_BRK_2WAY_96",
    "family": "BRK_2WAY",
    "L": 96,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.5,
    "stop_bars": 3,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 3,
    "setup_id": "S03_BRK_2WAY_24",
    "family": "BRK_2WAY",
    "L": 24,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.5,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 4,
    "setup_id": "S04_BRK_2WAY_48",
    "family": "BRK_2WAY",
    "L": 48,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.5,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 5,
    "setup_id": "S05_BRK_2WAY_120",
    "family": "BRK_2WAY",
    "L": 120,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.5,
    "stop_bars": 3,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 6,
    "setup_id": "S06_SMC_FVG_DISP_12",
    "family": "SMC_FVG_DISP",
    "L": 12,
    "vol_mult": 1.3,
    "thresh": 1.8,
    "sl_atr": 0.65,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 7,
    "setup_id": "S07_IND_SQZ_BRK_120",
    "family": "IND_SQZ_BRK",
    "L": 120,
    "vol_mult": 1.3,
    "thresh": 1.5,
    "sl_atr": 0.35,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 8,
    "setup_id": "S08_SMC_BOS_12",
    "family": "SMC_BOS",
    "L": 12,
    "vol_mult": 1.3,
    "thresh": 1.8,
    "sl_atr": 0.65,
    "stop_bars": 3,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 9,
    "setup_id": "S09_IND_RSI_ADX_12_12",
    "family": "IND_RSI_ADX",
    "L": 12,
    "vol_mult": 1.3,
    "thresh": 1.2,
    "sl_atr": 0.5,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 10,
    "setup_id": "S10_IND_RSI_ADX_12_18",
    "family": "IND_RSI_ADX",
    "L": 12,
    "vol_mult": 1.3,
    "thresh": 1.8,
    "sl_atr": 0.5,
    "stop_bars": 0,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_1_S01_S10",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 11,
    "setup_id": "S11_VOL_OBV_IMP_48_50_T610_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 6.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 2.0,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 12,
    "setup_id": "S12_VOL_OBV_IMP_48_50_T610_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 6.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 1.5,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 13,
    "setup_id": "S13_VOL_OBV_IMP_48_50_T510_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 5.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 2.0,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 14,
    "setup_id": "S14_VOL_OBV_IMP_48_50_T610_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 6.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 1.25,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 15,
    "setup_id": "S15_VOL_OBV_IMP_48_50_T610_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 6.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 1.0,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 16,
    "setup_id": "S16_VOL_OBV_IMP_48_50_T510_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.6,
    "tp1_r": 5.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 1.5,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 17,
    "setup_id": "S17_VOL_OBV_IMP_48_50_T510_H48",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.6,
    "tp1_r": 5.0,
    "tp2_r": 10.0,
    "max_hold_bars": 48,
    "trail_lock_r": 2.0,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 18,
    "setup_id": "S18_VOL_OBV_IMP_48_50_T58_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.35,
    "tp1_r": 5.0,
    "tp2_r": 8.0,
    "max_hold_bars": 36,
    "trail_lock_r": 2.0,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 19,
    "setup_id": "S19_VOL_OBV_IMP_48_50_T510_H36",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.6,
    "tp1_r": 5.0,
    "tp2_r": 10.0,
    "max_hold_bars": 36,
    "trail_lock_r": 1.25,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 20,
    "setup_id": "S20_VOL_OBV_IMP_48_50_T510_H48",
    "family": "VOL_OBV_IMP",
    "L": 48,
    "vz_th": 5.0,
    "vol_mult": 1.3,
    "body_min": 0.6,
    "sl_atr": 1.6,
    "tp1_r": 5.0,
    "tp2_r": 10.0,
    "max_hold_bars": 48,
    "trail_lock_r": 1.5,
    "batch_id": "BATCH_2_S11_S20",
    "ttl_seconds": 1800,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 21,
    "setup_id": "S21_WILLR21_HOOK",
    "family": "WILLR_HOOK",
    "L": 21,
    "vol_mult": 1.5,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 22,
    "setup_id": "S22_VOL_CLIMAX_32",
    "family": "VOL_CLIMAX_WICK",
    "L": 36,
    "vol_mult": 3.2,
    "wick_mult": 1.2,
    "range_mult": 1.8,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 23,
    "setup_id": "S23_LIQ_SWEEP_72",
    "family": "LIQ_SWEEP_CC",
    "L": 72,
    "vol_mult": 1.8,
    "wick_mult": 1.6,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 24,
    "setup_id": "S24_RSI48_DIVERGENCE",
    "family": "RSI_DIV",
    "L": 48,
    "vol_mult": 1.4,
    "div_pts": 5.0,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 25,
    "setup_id": "S25_ADX38_HOOK",
    "family": "ADX_HOOK",
    "L": 36,
    "vol_mult": 1.5,
    "adx_th": 38.0,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 26,
    "setup_id": "S26_MFI48_DIV",
    "family": "MFI_DIV",
    "L": 48,
    "vol_mult": 1.4,
    "div_pts": 6.0,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 27,
    "setup_id": "S27_NY_OPEN_SWEEP",
    "family": "SESSION_SWEEP",
    "L": 16,
    "vol_mult": 1.6,
    "wick_mult": 1.3,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 28,
    "setup_id": "S28_LIQ_SWEEP_96",
    "family": "LIQ_SWEEP_CC",
    "L": 96,
    "vol_mult": 1.8,
    "wick_mult": 1.6,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 29,
    "setup_id": "S29_PDAY_WICK2_FADE",
    "family": "LIQ_SWEEP_CC",
    "L": 24,
    "vol_mult": 2.0,
    "wick_mult": 2.0,
    "min_atr_pct": 0.0055,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  },
  {
    "rank": 30,
    "setup_id": "S30_MACD_DIVERGENCE",
    "family": "MACD_DIV",
    "L": 36,
    "vol_mult": 1.4,
    "min_atr_pct": 0.005,
    "min_atr_r": 0.90,
    "sl_atr": 0.30,
    "stop_bars": 1,
    "tp1_r": 3.0,
    "tp2_r": 3.5,
    "max_hold_bars": 48,
    "batch_id": "BATCH_3_S21_S30",
    "ttl_seconds": 2700,
    "scan_interval_seconds": 60,
    "expiry_policy": "SL_OR_ENTRY_OR_TIMEOUT"
  }
]
COOLDOWN_HOURS = 12
ENTRY_WINDOW_MINS = 60
ROUND_TRIP_COST_FRAC = 0.0021
def _fmt_ist(dt):
    return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
def _get_json(u):
    op = urllib.request.build_opener()
    op.process_response.clear()
    r = op.open(u, timeout=12)
    return r.status, json.loads(r.read().decode())
def _atr(df, n=14):
    pc = df["close"].shift(1)
    tr = pd.concat([df["high"]-df["low"], (df["high"]-pc).abs(), (df["low"]-pc).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1.0/n, adjust=False).mean()
def _eval_setup(df, cfg):
    L = cfg["L"]
    atr14 = _atr(df, 14)
    vol_ok = (atr14 / atr14.rolling(max(L, 20)).mean()) >= (cfg["vol_mult"] * 0.65)
    fam = cfg["family"]
    if fam == "IND_RSI_ADX":
        d = df["close"].diff()
        g = d.clip(lower=0.0).ewm(alpha=1.0/L, adjust=False).mean()
        l = (-d.clip(upper=0.0)).ewm(alpha=1.0/L, adjust=False).mean()
        rsi = 100.0 - (100.0 / (1.0 + g / l.replace(0.0, np.nan)))
        up, dn = df["high"].diff(), -df["low"].diff()
        pdm = pd.Series(np.where((up > dn) & (up > 0.0), up, 0.0), index=df.index)
        mdm = pd.Series(np.where((dn > up) & (dn > 0.0), dn, 0.0), index=df.index)
        al = _atr(df, L).replace(0.0, np.nan)
        pdi = 100.0 * pdm.ewm(alpha=1.0/L, adjust=False).mean() / al
        mdi = 100.0 * mdm.ewm(alpha=1.0/L, adjust=False).mean() / al
        dx = 100.0 * (pdi - mdi).abs() / (pdi + mdi).replace(0.0, np.nan)
        adx = dx.ewm(alpha=1.0/L, adjust=False).mean()
        adx_z = (adx - adx.rolling(50).mean()) / adx.rolling(50).std().replace(0.0, np.nan)
        lc = (rsi > 60.0) & (adx_z >= cfg["thresh"]) & vol_ok
        sc = (rsi < 40.0) & (adx_z >= cfg["thresh"]) & vol_ok
    elif fam == "BRK_2WAY":
        lc = (df["close"] > df["high"].rolling(L).max().shift(1)) & vol_ok
        sc = (df["close"] < df["low"].rolling(L).min().shift(1)) & vol_ok
    elif fam == "SMC_FVG_DISP":
        br = (df["high"] - df["low"]).replace(0.0, np.nan)
        disp = ((df["close"] - df["open"]).abs() / br).shift(1) >= 0.65
        lc = (((df["low"] - df["high"].shift(2)) / atr14) >= cfg["thresh"]) & disp & vol_ok
        sc = (((df["low"].shift(2) - df["high"]) / atr14) >= cfg["thresh"]) & disp & vol_ok
    elif fam == "IND_SQZ_BRK":
        sma, std = df["close"].rolling(20).mean(), df["close"].rolling(20).std()
        sqz = ((sma + 2.0*std) < (sma + 1.5*atr14)) & ((sma - 2.0*std) > (sma - 1.5*atr14))
        was_sqz = sqz.shift(1).rolling(6).sum() >= 6
        mom = df["close"] - df["close"].rolling(L).mean()
        lc = was_sqz & (~sqz) & (mom > 0.0) & vol_ok
        sc = was_sqz & (~sqz) & (mom < 0.0) & vol_ok
    elif fam == "SMC_BOS":
        sh = df["high"].rolling(L).max().shift(1)
        sl_b = df["low"].rolling(L).min().shift(1)
        lc = (df["close"] > sh).rolling(4).max().fillna(0).astype(bool) & (df["low"] <= sh) & (df["close"] > sh) & vol_ok
        sc = (df["close"] < sl_b).rolling(4).max().fillna(0).astype(bool) & (df["high"] >= sl_b) & (df["close"] < sl_b) & vol_ok
    elif fam in ("WILLR_HOOK", "VOL_CLIMAX_WICK", "LIQ_SWEEP_CC", "RSI_DIV", "ADX_HOOK", "MFI_DIV", "SESSION_SWEEP", "MACD_DIV"):
        v_col = "volume" if "volume" in df.columns else ("vol" if "vol" in df.columns else "v")
        o = pd.to_numeric(df["open"], errors="coerce").astype("float64")
        h = pd.to_numeric(df["high"], errors="coerce").astype("float64")
        l = pd.to_numeric(df["low"], errors="coerce").astype("float64")
        c = pd.to_numeric(df["close"], errors="coerce").astype("float64")
        v = pd.to_numeric(df[v_col], errors="coerce").astype("float64")
        vsma = v.rolling(20).mean()
        reg = (atr14 / c) >= cfg.get("min_atr_pct", 0.0)
        if fam == "WILLR_HOOK":
            hh, ll = h.rolling(L).max(), l.rolling(L).min()
            willr = -100.0 * (hh - c) / (hh - ll).replace(0.0, np.nan)
            sc = reg & (willr.shift(1) > -10.0) & (willr < -25.0) & (h.rolling(2).max() >= h.shift(2).rolling(24).max()) & (c < o) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (willr.shift(1) < -90.0) & (willr > -75.0) & (l.rolling(2).min() <= l.shift(2).rolling(24).min()) & (c > o) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l.rolling(2).min() - cfg["sl_atr"] * atr14, h.rolling(2).max() + cfg["sl_atr"] * atr14)
        elif fam == "ADX_HOOK":
            up_m, dn_m = h.diff(), -l.diff()
            pdm = pd.Series(np.where((up_m > dn_m) & (up_m > 0.0), up_m, 0.0), index=df.index)
            ndm = pd.Series(np.where((dn_m > up_m) & (dn_m > 0.0), dn_m, 0.0), index=df.index)
            pdi = 100.0 * pdm.ewm(alpha=1.0/14.0, adjust=False).mean() / atr14.replace(0.0, np.nan)
            ndi = 100.0 * ndm.ewm(alpha=1.0/14.0, adjust=False).mean() / atr14.replace(0.0, np.nan)
            adx14 = (100.0 * (pdi - ndi).abs() / (pdi + ndi).replace(0.0, np.nan)).ewm(alpha=1.0/14.0, adjust=False).mean()
            sc = reg & (adx14.shift(1) > cfg.get("adx_th", 38.0)) & (adx14 < adx14.shift(1)) & (h >= h.shift(1).rolling(L).max()) & (c < o) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (adx14.shift(1) > cfg.get("adx_th", 38.0)) & (adx14 < adx14.shift(1)) & (l <= l.shift(1).rolling(L).min()) & (c > o) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l.rolling(2).min() - cfg["sl_atr"] * atr14, h.rolling(2).max() + cfg["sl_atr"] * atr14)
        elif fam == "VOL_CLIMAX_WICK":
            rng, body = (h - l).clip(lower=1e-9), (c - o).abs().clip(lower=1e-9)
            u_wick, l_wick = h - np.maximum(o, c), np.minimum(o, c) - l
            prev_hi, prev_lo = h.shift(1).rolling(L).max(), l.shift(1).rolling(L).min()
            sc = reg & (v > cfg["vol_mult"] * vsma) & (rng > cfg.get("range_mult", 1.8) * atr14) & (u_wick >= cfg["wick_mult"] * body) & (c < o) & (h > prev_hi)
            lc = reg & (v > cfg["vol_mult"] * vsma) & (rng > cfg.get("range_mult", 1.8) * atr14) & (l_wick >= cfg["wick_mult"] * body) & (c > o) & (l < prev_lo)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        elif fam == "SESSION_SWEEP":
            body = (c - o).abs().clip(lower=1e-9)
            u_wick, l_wick = h - np.maximum(o, c), np.minimum(o, c) - l
            prev_hi, prev_lo = h.shift(1).rolling(L).max(), l.shift(1).rolling(L).min()
            in_sess = pd.Series(df.index.hour, index=df.index).isin([0, 1, 13, 14])
            sc = reg & in_sess & (h > prev_hi) & (c < prev_hi) & (c < o) & (u_wick >= cfg["wick_mult"] * body) & (v > cfg["vol_mult"] * vsma)
            lc = reg & in_sess & (l < prev_lo) & (c > prev_lo) & (c > o) & (l_wick >= cfg["wick_mult"] * body) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        elif fam == "RSI_DIV":
            d = c.diff()
            g = d.clip(lower=0.0).ewm(alpha=1.0/14.0, adjust=False).mean()
            ls = (-d.clip(upper=0.0)).ewm(alpha=1.0/14.0, adjust=False).mean()
            rsi14 = 100.0 - (100.0 / (1.0 + g / ls.replace(0.0, np.nan)))
            sc = reg & (h > h.shift(1).rolling(L).max()) & (rsi14 < rsi14.shift(1).rolling(L).max() - cfg.get("div_pts", 5.0)) & (rsi14 > 58.0) & (c < o) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (l < l.shift(1).rolling(L).min()) & (rsi14 > rsi14.shift(1).rolling(L).min() + cfg.get("div_pts", 5.0)) & (rsi14 < 42.0) & (c > o) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        elif fam == "MFI_DIV":
            tp = (h + l + c) / 3.0
            rmf = tp * v
            pmf = pd.Series(np.where(tp > tp.shift(1), rmf, 0.0), index=df.index).rolling(14).sum()
            nmf = pd.Series(np.where(tp < tp.shift(1), rmf, 0.0), index=df.index).rolling(14).sum().replace(0.0, np.nan)
            mfi = 100.0 - (100.0 / (1.0 + pmf / nmf))
            sc = reg & (h > h.shift(1).rolling(L).max()) & (mfi < mfi.shift(1).rolling(L).max() - cfg.get("div_pts", 6.0)) & (mfi > 62.0) & (c < o) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (l < l.shift(1).rolling(L).min()) & (mfi > mfi.shift(1).rolling(L).min() + cfg.get("div_pts", 6.0)) & (mfi < 38.0) & (c > o) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        elif fam == "MACD_DIV":
            macd = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
            hist = macd - macd.ewm(span=9, adjust=False).mean()
            sc = reg & (h > h.shift(1).rolling(L).max()) & (hist < hist.shift(1).rolling(L).max()) & (hist < hist.shift(1)) & (c < o) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (l < l.shift(1).rolling(L).min()) & (hist > hist.shift(1).rolling(L).min()) & (hist > hist.shift(1)) & (c > o) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        else:
            body = (c - o).abs().clip(lower=1e-9)
            u_wick, l_wick = h - np.maximum(o, c), np.minimum(o, c) - l
            prev_hi, prev_lo = h.shift(1).rolling(L).max(), l.shift(1).rolling(L).min()
            sc = reg & (h > prev_hi) & (c < prev_hi) & (c < o) & (u_wick >= cfg["wick_mult"] * body) & (v > cfg["vol_mult"] * vsma)
            lc = reg & (l < prev_lo) & (c > prev_lo) & (c > o) & (l_wick >= cfg["wick_mult"] * body) & (v > cfg["vol_mult"] * vsma)
            sl_cand = np.where(lc, l - cfg["sl_atr"] * atr14, h + cfg["sl_atr"] * atr14)
        fee_ok = (np.abs(c - sl_cand) >= cfg.get("min_atr_r", 0.90) * atr14)
        lc = lc & fee_ok
        sc = sc & fee_ok
    else:
        return None
    sig = pd.Series(np.where(lc, 1, np.where(sc, -1, 0)), index=df.index).shift(1).fillna(0).astype(int)
    s_now = int(sig.iloc[-1])
    atr_now = float(atr14.shift(1).iloc[-1])
    if s_now == 0 or np.isnan(atr_now) or atr_now <= 0:
        return None
    sym = df.attrs["symbol"]
    base = sym[:-4] if sym.endswith("USDT") else sym
    entry = float(df["open"].iloc[-1])
    if fam in ("WILLR_HOOK", "VOL_CLIMAX_WICK", "LIQ_SWEEP_CC", "RSI_DIV", "ADX_HOOK", "MFI_DIV", "SESSION_SWEEP", "MACD_DIV"):
        if fam in ("WILLR_HOOK", "ADX_HOOK"):
            ref_px = float(df["low"].shift(1).rolling(2).min().iloc[-1]) if s_now == 1 else float(df["high"].shift(1).rolling(2).max().iloc[-1])
        else:
            ref_px = float(df["low"].shift(1).iloc[-1]) if s_now == 1 else float(df["high"].shift(1).iloc[-1])
        sig_sl = ref_px - cfg["sl_atr"] * atr_now if s_now == 1 else ref_px + cfg["sl_atr"] * atr_now
        rdist = abs(entry - sig_sl)
        if rdist <= 0 or (s_now == 1 and sig_sl >= entry) or (s_now == -1 and sig_sl <= entry):
            return None
    else:
        rdist = cfg["sl_atr"] * atr_now
    bar_ts = df.index[-1]
    sid = cfg["setup_id"]
    ts_sec = int(bar_ts.timestamp())
    ttl_sec = int(cfg["ttl_seconds"])
    exp_dt = (bar_ts + pd.Timedelta(seconds=ttl_sec)).to_pydatetime()
    return {"signal_id": f"{sid}_{sym}_{ts_sec}", "rank": cfg["rank"], "batch_id": cfg.get("batch_id", "BATCH_1_S01_S10"), "setup_id": sid, "symbol": sym, "base": base, "quote": "USDT", "side": "LONG" if s_now == 1 else "SHORT", "entry": round(entry, 6), "sl": round(entry - s_now * rdist, 6), "active_sl": round(entry - s_now * rdist, 6), "tp1": round(entry + s_now * cfg["tp1_r"] * rdist, 6), "tp2": round(entry + s_now * cfg["tp2_r"] * rdist, 6), "tp1_r": cfg["tp1_r"], "tp2_r": cfg["tp2_r"], "tp1_hit": False, "max_hold_bars": cfg["max_hold_bars"], "stop_bars": cfg["stop_bars"], "ttl_seconds": ttl_sec, "expires_at": exp_dt, "global_status": "OPEN", "actual_outcome_r": 0.0, "created_at": bar_ts.to_pydatetime(), "signal_time_ist": _fmt_ist(bar_ts.to_pydatetime()), "bar_open_ms": ts_sec * 1000}
def _eval_open(sig_doc, df, fmap, has_confirmed_users, now_utc):
    entry, orig_sl, tp1, tp2 = float(sig_doc["entry"]), float(sig_doc["sl"]), float(sig_doc["tp1"]), float(sig_doc["tp2"])
    tp1_r, tp2_r = float(sig_doc.get("tp1_r", 3.0)), float(sig_doc.get("tp2_r", 3.5))
    max_hold = int(sig_doc.get("max_hold_bars", 48))
    pos = 1 if sig_doc["side"] == "LONG" else -1
    rdist = abs(entry - orig_sl)
    if rdist <= 0:
        return None
    cat = sig_doc.get("created_at")
    entry_ts = pd.Timestamp(cat, tz="UTC") if isinstance(cat, str) else (pd.Timestamp(cat).tz_convert("UTC") if getattr(cat, "tzinfo", None) else pd.Timestamp(cat, tz="UTC"))
    # Check intrabar + closed bars from entry_ts through current bar (df.index[-1])
    all_bars = df[df.index >= entry_ts]
    closed_bars = df[(df.index >= entry_ts) & (df.index < df.index[-1])]
    tp1_done, active_sl, acc_r = False, orig_sl, 0.0
    fee_r = ROUND_TRIP_COST_FRAC * (entry / rdist)
    status, close_px, disc_reason = "OPEN", None, None
    # 1. Check closed bars first
    for idx, row in closed_bars.iterrows():
        fr = fmap.get(int(idx.timestamp() * 1000), 0.0)
        if fr != 0.0:
            acc_r -= pos * fr * (float(row["close"]) / rdist)
        rem_w = 0.5 if tp1_done else 1.0
        hi, lo, cl = float(row["high"]), float(row["low"]), float(row["close"])
        if pos == 1:
            if lo <= active_sl:
                acc_r += (-rem_w if not tp1_done else 0.0) - fee_r; status = "TP1_HIT" if tp1_done else "SL_HIT"; close_px = active_sl; break
            if not tp1_done and hi >= tp1:
                acc_r += 0.5 * tp1_r; tp1_done = True; active_sl = entry
            if tp1_done and hi >= tp2:
                acc_r += 0.5 * tp2_r - fee_r; status = "TP2_HIT"; close_px = tp2; break
        else:
            if hi >= active_sl:
                acc_r += (-rem_w if not tp1_done else 0.0) - fee_r; status = "TP1_HIT" if tp1_done else "SL_HIT"; close_px = active_sl; break
            if not tp1_done and lo <= tp1:
                acc_r += 0.5 * tp1_r; tp1_done = True; active_sl = entry
            if tp1_done and lo <= tp2:
                acc_r += 0.5 * tp2_r - fee_r; status = "TP2_HIT"; close_px = tp2; break
        if int((idx - entry_ts).total_seconds() // 3600) + 1 >= max_hold:
            pnl_r = ((cl - entry) / rdist) if pos == 1 else ((entry - cl) / rdist)
            acc_r += rem_w * pnl_r - fee_r; status = "EXPIRED"; close_px = cl; break
    # 2. Intrabar SL check on current open bar for fast 15-min discontinuation/stop detection
    if status == "OPEN" and not all_bars.empty:
        cur = all_bars.iloc[-1]
        c_hi, c_lo = float(cur["high"]), float(cur["low"])
        if (pos == 1 and c_lo <= active_sl) or (pos == -1 and c_hi >= active_sl):
            acc_r += (-1.0 if not tp1_done else 0.0) - fee_r; status = "TP1_HIT" if tp1_done else "SL_HIT"; close_px = active_sl
    # 3. Preserve full 48-bar shadow outcome alongside user entry window discontinuation
    shadow_status = status
    shadow_r = round(acc_r, 4)
    shadow_final = shadow_status in ("SL_HIT", "TP1_HIT", "TP2_HIT", "EXPIRED")
    age_secs = (now_utc - entry_ts.to_pydatetime()).total_seconds()
    entry_ttl_secs = int(sig_doc.get("ttl_seconds") or (ENTRY_WINDOW_MINS * 60))
    if not has_confirmed_users:
        if status in ("SL_HIT", "TP1_HIT", "TP2_HIT", "EXPIRED"):
            disc_reason = f"{status}_BEFORE_ACTION"; status = "DISCONTINUED"
        elif age_secs >= entry_ttl_secs:
            disc_reason = "ENTRY_WINDOW_CLOSED"; status = "DISCONTINUED"; close_px = float(all_bars.iloc[-1]["close"]) if not all_bars.empty else entry
    return {"global_status": status, "tp1_hit": tp1_done, "active_sl": round(active_sl, 6), "actual_outcome_r": round(acc_r, 4), "close_price": close_px, "discontinued_reason": disc_reason, "shadow_status": shadow_status, "shadow_outcome_r": shadow_r, "shadow_final": shadow_final}
@app.function(region="ap", image=modal.Image.debian_slim().pip_install("pandas", "numpy", "firebase-admin"), secrets=[modal.Secret.from_name("rupaiyya-firebase"), modal.Secret.from_name("rupaiyya-telegram")], timeout=240, schedule=modal.Cron("2,17,32,47 * * * *"))
def run_live_cycle():
    import firebase_admin
    from firebase_admin import credentials, firestore, messaging
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["SERVICE_ACCOUNT_JSON"])))
    db = firestore.client()
    now_utc = datetime.now(timezone.utc)
    now_ist_str = _fmt_ist(now_utc)
    open_map = {d.id: dict(d.to_dict(), signal_id=d.id) for d in db.collection("signals").where("global_status", "==", "OPEN").stream()}
    for d in db.collection("signals").where("shadow_final", "==", False).stream():
        open_map.setdefault(d.id, dict(d.to_dict(), signal_id=d.id))
    open_signals = list(open_map.values())
    confirmed_sig_ids = {sid for u in db.collection("users").stream() for sid in ((u.to_dict() or {}).get("active_signal_ids") or [])}
    try:
        confirmed_sig_ids |= {us.to_dict().get("signal_id") for us in [us for us in db.collection_group("user_signals").stream() if (us.to_dict() or {}).get("action") == "CONFIRMED"]}
    except Exception:
        pass
        try:
            confirmed_sig_ids |= {us.to_dict().get("signal_id") for us in [us for us in db.collection_group("user_signals").stream() if (us.to_dict() or {}).get("action") == "CONFIRMED"]}
        except Exception:
            pass
    recent_syms = {}
    cutoff_12h = now_utc - timedelta(hours=COOLDOWN_HOURS)
    for d in db.collection("signals").order_by("created_at", direction=firestore.Query.DESCENDING).limit(100).stream():
        it = d.to_dict(); sym = it.get("symbol"); cat = it.get("created_at")
        if sym and cat:
            ts = pd.Timestamp(cat).tz_convert("UTC") if getattr(cat, "tzinfo", None) else pd.Timestamp(cat, tz="UTC")
            if ts >= cutoff_12h and sym not in recent_syms:
                recent_syms[sym] = ts
    st, ex = _get_json(f"{FAPI_BASE}/fapi/v1/exchangeInfo")
    if st != 200:
        return {"error": f"exchangeInfo HTTP {st}"}
    smap = {x["symbol"]: x["status"] for x in ex.get("symbols", []) if x.get("contractType") == "PERPETUAL"}
    active_syms = [s for s in UNIVERSE_51 if smap.get(s) == "TRADING"]
    market_dfs, errors = {}, {}
    for sym in active_syms:
        kst, krows = _get_json(f"{FAPI_BASE}/fapi/v1/klines?symbol={sym}&interval=1h&limit=220")
        if kst != 200 or not isinstance(krows, list) or len(krows) < 200:
            errors[sym] = f"HTTP {kst}"; continue
        df = pd.DataFrame(krows, columns=["ot","open","high","low","close","vol","ct","qv","tr","tbb","tbq","ig"])
        df["ts"] = pd.to_datetime(df["ot"], unit="ms", utc=True)
        for c in ("open", "high", "low", "close"):
            df[c] = df[c].astype(float)
        df = df.sort_values("ts").drop_duplicates("ts").set_index("ts")
        if (df.index.to_series().diff().dropna() != pd.Timedelta(hours=1)).any():
            errors[sym] = "Non-contiguous 1h bars"; continue
        df.attrs["symbol"] = sym; market_dfs[sym] = df
    lc_updates = []
    for sig in open_signals:
        sym = sig.get("symbol")
        if sym not in market_dfs:
            continue
        fst, frows = _get_json(f"{FAPI_BASE}/fapi/v1/fundingRate?symbol={sym}&limit=100")
        fmap = {int(x["fundingTime"]): float(x["fundingRate"]) for x in frows} if fst == 200 and isinstance(frows, list) else {}
        has_conf = sig["signal_id"] in confirmed_sig_ids
        res = _eval_open(sig, market_dfs[sym], fmap, has_conf, now_utc)
        if not res:
            continue
        up = {"global_status": res["global_status"], "tp1_hit": res["tp1_hit"], "active_sl": res["active_sl"], "actual_outcome_r": res["actual_outcome_r"], "shadow_status": res["shadow_status"], "shadow_outcome_r": res["shadow_outcome_r"], "shadow_final": res["shadow_final"], "updated_at": firestore.SERVER_TIMESTAMP, "updated_at_ist": now_ist_str}
        if res["global_status"] != "OPEN":
            up["closed_at"] = firestore.SERVER_TIMESTAMP
            up["closed_at_ist"] = now_ist_str
            if res["close_price"] is not None:
                up["close_price"] = res["close_price"]
        if res["global_status"] == "DISCONTINUED":
            up["discontinued_at"] = firestore.SERVER_TIMESTAMP
            up["discontinued_at_ist"] = now_ist_str
            up["discontinued_reason"] = res["discontinued_reason"]
        db.collection("signals").document(sig["signal_id"]).set(up, merge=True)
        lc_updates.append({"signal_id": sig["signal_id"], "ist": now_ist_str, **res})
        if res["global_status"] not in ("OPEN", "DISCONTINUED"):
            sid_closed = sig["signal_id"]
            for udoc in db.collection("users").where("active_signal_ids", "array_contains", sid_closed).stream():
                tref = udoc.reference.collection("user_trades").document(sid_closed)
                tref.set({"status": res["global_status"], "realized_r": res["actual_outcome_r"], "exit_price": res.get("close_price"), "close_reason": res["global_status"], "closed_at": firestore.SERVER_TIMESTAMP, "closed_at_ist": now_ist_str}, merge=True)
                udoc.reference.set({"active_signal_ids": firestore.ArrayRemove([sid_closed]), "active_trade_count": firestore.Increment(-1), "updated_at": firestore.SERVER_TIMESTAMP}, merge=True)
            try:
                for us in db.collection_group("user_signals").where("signal_id", "==", sid_closed).where("status", "==", "ACTIVE").stream():
                    uref = us.reference.parent.parent
                    us.reference.set({"status": res["global_status"], "outcome_r": res["actual_outcome_r"], "closed_at": firestore.SERVER_TIMESTAMP, "closed_at_ist": now_ist_str}, merge=True)
                    if uref:
                        uref.set({"active_count": firestore.Increment(-1)}, merge=True)
            except Exception:
                pass
    open_syms = {s.get("symbol") for s in open_signals}
    published, skipped_cd, candidates = [], [], []
    for sym, df in market_dfs.items():
        if sym in open_syms or sym in recent_syms:
            skipped_cd.append(sym); continue
        hits = [h for cfg in SETUPS if (h := _eval_setup(df, cfg))]
        if not hits:
            continue
        hits.sort(key=lambda x: x["rank"])
        candidates.append(hits[0])
    candidates.sort(key=lambda x: (x["rank"], x["symbol"]))
    side_counts = {"LONG": 0, "SHORT": 0}
    for best in candidates:
        sd = best["side"]
        if side_counts.get(sd, 0) >= 2:
            continue
        dref = db.collection("signals").document(best["signal_id"])
        if not dref.get().exists:
            best["shadow_status"] = "OPEN"
            best["shadow_outcome_r"] = 0.0
            best["shadow_final"] = False
            dref.set(best)
            published.append({k: v for k, v in best.items() if k != "created_at"})
            side_counts[sd] = side_counts.get(sd, 0) + 1
    fcm_sent = 0
    if published:
        tokens = []
        for u in db.collection("users").where("push_enabled", "==", True).stream():
            ft = (u.to_dict() or {}).get("fcm_tokens") or []
            tokens.extend([t for t in ft if isinstance(t, str) and t.strip()] if isinstance(ft, list) else ([ft.strip()] if isinstance(ft, str) and ft.strip() else []))
        unique_tokens = list(dict.fromkeys(tokens))
        if unique_tokens:
            if len(published) == 1:
                sig = published[0]
                n_title = f"{sig['base']}/USDT {sig['side']} Signal"
                n_body = f"Entry {sig['entry']} | SL {sig['sl']} | TP1 {sig['tp1']}"
                n_data = {"signal_id": sig["signal_id"], "symbol": sig["symbol"], "side": sig["side"], "route": "signals"}
            else:
                bases = [s["base"] for s in published]
                preview = ", ".join(bases[:3]) + (f" +{len(bases)-3} more" if len(bases) > 3 else "")
                n_title = f"{len(published)} New Signals Ready"
                n_body = f"{preview} • Tap to review setups"
                n_data = {"count": str(len(published)), "route": "signals"}
            for tok in unique_tokens:
                try:
                    messaging.send(messaging.Message(notification=messaging.Notification(title=n_title, body=n_body), data=n_data, token=tok))
                    fcm_sent += 1
                except Exception:
                    pass

    tg_tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    tg_cid = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if tg_tok and tg_cid and published:
        for sig in published:
            sid_t = sig["signal_id"]
            msg_t = (
                f"<b>{sig['symbol']} {sig['side']}</b> (<code>{sig['setup_id']}</code>)\n"
                f"Entry: <code>{sig['entry']}</code> | SL: <code>{sig['sl']}</code>\n"
                f"TP1: <code>{sig['tp1']}</code> | TP2: <code>{sig['tp2']}</code>"
            )
            rm = {
                "inline_keyboard": [[
                    {"text": "✅ Approve", "callback_data": f"confirm:{sid_t}"},
                    {"text": "❌ Reject", "callback_data": f"reject:{sid_t}"},
                ]]
            }
            try:
                requests.post(
                    f"https://api.telegram.org/bot{tg_tok}/sendMessage",
                    json={"chat_id": tg_cid, "text": msg_t, "parse_mode": "HTML", "reply_markup": rm},
                    timeout=10,
                )
            except Exception:
                pass

    return {"mode": "LIVE_PROD_V2_15M_IST", "run_ist": now_ist_str, "active_symbols_checked": len(market_dfs), "errors": errors, "lifecycle_updates": lc_updates, "skipped_cooldown_or_open": skipped_cd, "published_count": len(published), "published": published, "fcm_sent_count": fcm_sent}
FAST_SCAN_INTERVAL_SEC = 60  # sub-1H scan cadence for live countdown & SL-first invalidation
def compute_signal_expiry(setup: dict, signal_ts: int) -> dict:
    ttl_sec = int(setup.get('ttl_seconds', 1800))
    scan_sec = int(setup.get('scan_interval_seconds', FAST_SCAN_INTERVAL_SEC))
    return {
        'signal_ts': int(signal_ts),
        'expires_at': int(signal_ts) + ttl_sec,
        'ttl_seconds': ttl_sec,
        'scan_interval_seconds': scan_sec,
        'expiry_policy': 'SL_OR_ENTRY_OR_TIMEOUT',
        'status': 'PENDING',
    }

@app.function(region="ap", image=modal.Image.debian_slim().pip_install("firebase-admin", "numpy", "pandas"), secrets=[modal.Secret.from_name("rupaiyya-firebase"), modal.Secret.from_name("rupaiyya-telegram")], timeout=120)
def backfill_open_signals():
    import firebase_admin
    from firebase_admin import credentials, firestore
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["SERVICE_ACCOUNT_JSON"])))
    db = firestore.client()
    ttl_by_setup = {s["setup_id"]: int(s["ttl_seconds"]) for s in SETUPS}
    updated = []
    for d in db.collection("signals").where("global_status", "==", "OPEN").stream():
        x = d.to_dict() or {}
        if x.get("expires_at") is not None and x.get("ttl_seconds") is not None:
            continue
        cat = x.get("created_at")
        if not cat:
            continue
        entry_ts = pd.Timestamp(cat, tz="UTC") if isinstance(cat, str) else (pd.Timestamp(cat).tz_convert("UTC") if getattr(cat, "tzinfo", None) else pd.Timestamp(cat, tz="UTC"))
        ttl_sec = int(x.get("ttl_seconds") or ttl_by_setup.get(x.get("setup_id"), 2700 if int(x.get("rank", 1)) <= 10 else 1800))
        exp_dt = (entry_ts + pd.Timedelta(seconds=ttl_sec)).to_pydatetime()
        d.reference.set({"ttl_seconds": ttl_sec, "expires_at": exp_dt}, merge=True)
        updated.append({"signal_id": d.id, "ttl_seconds": ttl_sec, "expires_at": exp_dt.isoformat()})
    return {"backfilled_count": len(updated), "updated": updated}

try:
    from fastapi import Header, HTTPException
except ImportError:
    Header = lambda d=None: d
    HTTPException = Exception


def _notify_tg_error(context_name: str, exc: Exception):
    import html, traceback, requests
    tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    cid = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not tok or not cid:
        return
    tb = traceback.format_exc()
    msg = f"🚨 <b>{html.escape(context_name)}</b>\n<code>{html.escape(str(exc)[:1200])}</code>"
    try:
        requests.post(
            f"https://api.telegram.org/bot{tok}/sendMessage",
            json={"chat_id": cid, "text": msg, "parse_mode": "HTML"},
            timeout=10,
        )
        if len(tb) > 400:
            requests.post(
                f"https://api.telegram.org/bot{tok}/sendDocument",
                data={"chat_id": cid, "caption": f"Traceback: {context_name}"},
                files={"document": (f"{context_name}_traceback.txt", tb.encode("utf-8"), "text/plain")},
                timeout=15,
            )
    except Exception:
        pass


@app.function(
    region="ap",
    image=modal.Image.debian_slim().pip_install("fastapi[standard]", "firebase-admin", "pandas", "requests"),
    secrets=[modal.Secret.from_name("rupaiyya-firebase"), modal.Secret.from_name("rupaiyya-telegram")],
    timeout=60,
    scaledown_window=300,
)
@modal.fastapi_endpoint(method="POST")
def telegram_webhook(update: dict):
    import base64
    import html
    import requests
    import firebase_admin
    from datetime import datetime, timezone
    from firebase_admin import credentials, firestore
    from collections import defaultdict

    tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    allowed_cid = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    gh_url = "https://api.github.com/repos/ahmednabeelshah/Rupaiyya/contents/production_scanner_v1.py"

    def get_db():
        if not firebase_admin._apps:
            firebase_admin.initialize_app(
                credentials.Certificate(json.loads(os.environ["SERVICE_ACCOUNT_JSON"]))
            )
        return firestore.client()

    def resolve_uid(db):
        cfg_doc = db.collection("config").document("trading").get()
        if cfg_doc.exists:
            p_uid = ((cfg_doc.to_dict() or {}).get("primary_uid") or "").strip()
            if p_uid:
                return p_uid
        uid = os.environ.get("TELEGRAM_USER_UID", "").strip()
        if uid:
            return uid
        q = list(db.collection("users").where("telegram_chat_id", "==", allowed_cid).limit(1).stream())
        if q:
            return q[0].id
        users = list(db.collection("users").stream())
        primary = sorted(
            users,
            key=lambda u: (
                int((u.to_dict() or {}).get("active_trade_count") or 0),
                len((u.to_dict() or {}).get("fcm_tokens") or []),
            ),
            reverse=True,
        )
        return primary[0].id if primary else ""

    def send_text_or_doc(chat_id, text_html, raw_fallback="", filename="output.txt"):
        if len(text_html) <= 3800:
            requests.post(
                f"https://api.telegram.org/bot{tok}/sendMessage",
                json={"chat_id": chat_id, "text": text_html, "parse_mode": "HTML"},
                timeout=15,
            )
        else:
            payload_txt = raw_fallback or text_html
            requests.post(
                f"https://api.telegram.org/bot{tok}/sendDocument",
                data={"chat_id": chat_id, "caption": f"Output attached ({len(payload_txt)} chars)"},
                files={"document": (filename, payload_txt.encode("utf-8"), "text/plain")},
                timeout=20,
            )

    def fetch_github_code():
        pat = os.environ.get("GITHUB_PAT", "").strip()
        headers = {"Authorization": f"Bearer {pat}", "Accept": "application/vnd.github+json"}
        res = requests.get(gh_url, headers=headers, timeout=15)
        if res.status_code != 200:
            raise RuntimeError(f"GitHub GET {res.status_code}: {res.text[:200]}")
        meta = res.json()
        if meta.get("content"):
            code_txt = base64.b64decode(meta["content"]).decode("utf-8")
        elif meta.get("download_url"):
            code_txt = requests.get(meta["download_url"], headers=headers, timeout=20).text
        else:
            raise RuntimeError("GitHub response missing both content and download_url")
        return code_txt, meta["sha"]

    def push_code_to_github(new_code, commit_msg, sha=None):
        compile(new_code, "production_scanner_v1.py", "exec")
        pat = os.environ.get("GITHUB_PAT", "").strip()
        headers = {"Authorization": f"Bearer {pat}", "Accept": "application/vnd.github+json"}
        if not sha:
            _, sha = fetch_github_code()
        return requests.put(
            gh_url,
            headers=headers,
            json={
                "message": commit_msg,
                "content": base64.b64encode(new_code.encode("utf-8")).decode("utf-8"),
                "sha": sha,
            },
            timeout=20,
        )

    try:
        # 1. Inline button taps (Approve / Reject)
        cb = update.get("callback_query")
        if cb:
            cb_cid = str(((cb.get("message") or {}).get("chat") or {}).get("id", ""))
            cb_id = cb.get("id")
            data = str(cb.get("data") or "")
            if cb_cid != allowed_cid or ":" not in data:
                return {"ok": True}

            action, sid = data.split(":", 1)
            db = get_db()
            uid = resolve_uid(db)
            if not uid:
                requests.post(
                    f"https://api.telegram.org/bot{tok}/answerCallbackQuery",
                    json={"callback_query_id": cb_id, "text": "No Firestore user mapped", "show_alert": True},
                    timeout=10,
                )
                return {"ok": True}

            sig_ref = db.collection("signals").document(sid)
            user_ref = db.collection("users").document(uid)
            cfg_ref = db.collection("config").document("trading")
            dec_ref = user_ref.collection("user_signals").document(sid)
            tx = db.transaction()

            @firestore.transactional
            def _tg_act(transaction):
                u_snap = user_ref.get(transaction=transaction)
                c_snap = cfg_ref.get(transaction=transaction)
                d_snap = dec_ref.get(transaction=transaction)
                s_snap = sig_ref.get(transaction=transaction)
                if not s_snap.exists:
                    return False, "Signal not found", "Signal not found"

                sd = s_snap.to_dict() or {}
                if d_snap.exists:
                    prev = (d_snap.to_dict() or {}).get("action", "ACTED")
                    return False, f"Already {prev}", f"Signal already {prev}"

                if action == "reject":
                    transaction.set(
                        dec_ref,
                        {
                            "signal_id": sid,
                            "action": "REJECTED",
                            "status": "SKIPPED",
                            "action_at": firestore.SERVER_TIMESTAMP,
                            "symbol": sd.get("symbol"),
                        },
                    )
                    return True, "Rejected", f"❌ REJECTED | {sd.get('symbol') or sid}"

                if sd.get("global_status") != "OPEN":
                    return False, f"Status is {sd.get('global_status')}", f"Signal already {sd.get('global_status')}"

                exp = sd.get("expires_at")
                if exp is not None:
                    exp_dt = (
                        datetime.fromtimestamp(exp, tz=timezone.utc)
                        if isinstance(exp, (int, float))
                        else (exp if exp.tzinfo else exp.replace(tzinfo=timezone.utc))
                    )
                    if exp_dt <= datetime.now(timezone.utc):
                        return False, "Signal expired", "⏳ Signal expired"

                ud = u_snap.to_dict() or {}
                cd = (c_snap.to_dict() if c_snap.exists else {}) or {}
                active_ids = list(ud.get("active_signal_ids") or [])
                if sid in active_ids:
                    return False, "Already active", "Signal already active"

                max_slots = int(cd.get("max_concurrent_trades") or ud.get("max_concurrent_trades") or ud.get("max_slots") or 5)
                cur_active = max(len(active_ids), int(ud.get("active_trade_count") or ud.get("active_count") or 0))
                if cur_active >= max_slots:
                    return False, f"All {max_slots} slots in use", f"All {max_slots} trade slots in use"

                risk_pct = float(cd.get("risk_pct") or ud.get("risk_pct") or 1.0)
                entry_px = float(sd.get("entry") or 0.0)
                transaction.set(
                    dec_ref,
                    {
                        "signal_id": sid,
                        "action": "CONFIRMED",
                        "status": "ACTIVE",
                        "action_at": firestore.SERVER_TIMESTAMP,
                        "user_entry_price": entry_px,
                        "user_risk_pct": risk_pct,
                        "symbol": sd.get("symbol"),
                        "base": sd.get("base"),
                        "side": sd.get("side"),
                        "entry": sd.get("entry"),
                        "sl": sd.get("sl"),
                        "tp1": sd.get("tp1"),
                        "tp2": sd.get("tp2"),
                    },
                )
                transaction.set(
                    user_ref,
                    {
                        "active_signal_ids": firestore.ArrayUnion([sid]),
                        "active_trade_count": cur_active + 1,
                        "active_count": cur_active + 1,
                        "confirmed_count": firestore.Increment(1),
                        "updated_at": firestore.SERVER_TIMESTAMP,
                        "telegram_chat_id": allowed_cid,
                    },
                    merge=True,
                )
                return True, f"Approved (Slot {cur_active + 1}/{max_slots})", f"✅ APPROVED — Slot {cur_active + 1}/{max_slots} | {sd.get('symbol') or sid}"

            _, toast_txt, status_line = _tg_act(tx)
            requests.post(
                f"https://api.telegram.org/bot{tok}/answerCallbackQuery",
                json={"callback_query_id": cb_id, "text": toast_txt},
                timeout=10,
            )
            orig_txt = (cb.get("message") or {}).get("text", "")
            new_txt = f"{html.escape(orig_txt)}\n\n<b>{html.escape(status_line)}</b>"
            requests.post(
                f"https://api.telegram.org/bot{tok}/editMessageText",
                json={
                    "chat_id": cb_cid,
                    "message_id": (cb.get("message") or {}).get("message_id"),
                    "text": new_txt,
                    "parse_mode": "HTML",
                },
                timeout=10,
            )
            return {"ok": True}

        msg = update.get("message") or update.get("edited_message") or {}
        cid = str((msg.get("chat") or {}).get("id", ""))
        if not cid or cid != allowed_cid:
            return {"ok": True}

        # 2. Document upload handler (.py file with caption /upload)
        doc_obj = msg.get("document")
        caption = (msg.get("caption") or "").strip().lower()
        if doc_obj and caption.startswith("/upload"):
            fname = doc_obj.get("file_name") or ""
            if not fname.endswith(".py"):
                send_text_or_doc(cid, "❌ Upload rejected: file must end with <code>.py</code>.")
                return {"ok": True}
            f_meta = requests.get(
                f"https://api.telegram.org/bot{tok}/getFile",
                params={"file_id": doc_obj["file_id"]},
                timeout=15,
            ).json()
            f_path = f_meta["result"]["file_path"]
            raw_py = requests.get(
                f"https://api.telegram.org/file/bot{tok}/{f_path}",
                timeout=20,
            ).content.decode("utf-8")
            gh_res = push_code_to_github(raw_py, f"Mobile /upload ({fname}) via Telegram")
            send_text_or_doc(
                cid,
                f"✅ Syntax verified & pushed <code>{html.escape(fname)}</code> (<b>{gh_res.status_code}</b>). Auto-deploying Modal...",
            )
            return {"ok": True}

        # 3. Slash commands
        raw_text = (msg.get("text") or "").strip()
        parts = raw_text.split()
        cmd = parts[0].lower() if parts else ""
        if not cmd.startswith("/"):
            return {"ok": True}

        db = get_db()
        if cmd == "/slots":
            uid = resolve_uid(db)
            if len(parts) < 2 or not parts[1].isdigit():
                c_doc = db.collection("config").document("trading").get()
                cur_max = ((c_doc.to_dict() if c_doc.exists else {}) or {}).get("max_concurrent_trades", 5)
                rep = f"Universal max slots: <b>{cur_max}</b>\nUsage: <code>/slots 10</code>"
            else:
                new_max = max(1, min(50, int(parts[1])))
                db.collection("config").document("trading").set(
                    {
                        "max_concurrent_trades": new_max,
                        "primary_uid": uid,
                        "updated_at": firestore.SERVER_TIMESTAMP,
                    },
                    merge=True,
                )
                if uid:
                    db.collection("users").document(uid).set(
                        {
                            "max_concurrent_trades": new_max,
                            "max_slots": new_max,
                            "updated_at": firestore.SERVER_TIMESTAMP,
                        },
                        merge=True,
                    )
                rep = f"✅ Universal max slots updated to <b>{new_max}</b> across config & user profile."
        elif cmd == "/getfile":
            code_txt, _ = fetch_github_code()
            requests.post(
                f"https://api.telegram.org/bot{tok}/sendDocument",
                data={"chat_id": cid, "caption": f"production_scanner_v1.py ({len(code_txt)} chars)"},
                files={"document": ("production_scanner_v1.py", code_txt.encode("utf-8"), "text/x-python")},
                timeout=20,
            )
            return {"ok": True}
        elif cmd == "/pull":
            if len(parts) < 2 or not parts[1].startswith("http"):
                rep = "Usage: <code>/pull https://raw.githubusercontent.com/...</code>"
            else:
                raw_py = requests.get(parts[1].strip(), timeout=20).text
                gh_res = push_code_to_github(raw_py, "Mobile /pull via Telegram")
                rep = f"✅ Syntax verified & deployed from URL (<b>{gh_res.status_code}</b>)."
        elif cmd == "/audit":
            st = defaultdict(lambda: {"n": 0, "w": 0, "l": 0, "r": 0.0})
            tot = 0
            for doc in db.collection("signals").stream():
                tot += 1
                d = doc.to_dict() or {}
                if d.get("global_status", "") in ("OPEN", "DISCONTINUED"):
                    continue
                sid = d.get("setup_id") or doc.id.split("_")[0]
                r = float(
                    d.get("actual_outcome_r")
                    if d.get("actual_outcome_r") is not None
                    else (d.get("shadow_outcome_r") or 0.0)
                )
                st[sid]["n"] += 1
                st[sid]["w"] += int(r > 0)
                st[sid]["l"] += int(r < 0)
                st[sid]["r"] += r
            rows = sorted(st.items(), key=lambda x: (x[1]["r"], -x[1]["l"]))
            lines = [f"{k[:22]:<22} {v['n']:>2} {int(round(v['w']/v['n']*100)):>3}% {v['r']:>+6.2f}" for k, v in rows]
            raw_table = "\n".join(["SETUP                  N   W%      R"] + lines)
            rep = (
                f"Setup Audit ({tot}): None"
                if not st
                else f"<b>Attribution</b> ({tot})\n<pre>{html.escape(raw_table)}</pre>"
            )
            send_text_or_doc(cid, rep, raw_fallback=raw_table, filename="audit_report.txt")
            return {"ok": True}
        elif cmd == "/open":
            open_docs = list(db.collection("signals").where("global_status", "==", "OPEN").stream())
            if not open_docs:
                rep = "<b>Open:</b> 0"
            else:
                for odoc in open_docs[:15]:
                    d = odoc.to_dict() or {}
                    sid_t = odoc.id
                    msg_t = (
                        f"<b>{d.get('symbol') or sid_t} {d.get('side', '')}</b> (<code>{d.get('setup_id', '')}</code>)\n"
                        f"Entry: <code>{d.get('entry')}</code> | SL: <code>{d.get('sl')}</code> | TP1: <code>{d.get('tp1')}</code>"
                    )
                    rm = {
                        "inline_keyboard": [[
                            {"text": "✅ Approve", "callback_data": f"confirm:{sid_t}"},
                            {"text": "❌ Reject", "callback_data": f"reject:{sid_t}"},
                        ]]
                    }
                    requests.post(
                        f"https://api.telegram.org/bot{tok}/sendMessage",
                        json={"chat_id": cid, "text": msg_t, "parse_mode": "HTML", "reply_markup": rm},
                        timeout=10,
                    )
                return {"ok": True}
        elif cmd == "/status":
            n = len(list(db.collection("signals").where("global_status", "==", "OPEN").stream()))
            rep = f"<b>Online</b> | Open signals: <b>{n}</b>"
        elif cmd == "/scan":
            run_live_cycle.spawn()
            rep = "Spawned <code>run_live_cycle</code>."
        elif cmd == "/backfill":
            backfill_open_signals.spawn()
            rep = "Spawned <code>backfill_open_signals</code>."
        elif cmd == "/redeploy":
            pat = os.environ.get("GITHUB_PAT", "").strip()
            res = requests.post(
                "https://api.github.com/repos/ahmednabeelshah/Rupaiyya/actions/workflows/deploy.yml/dispatches",
                headers={"Authorization": f"Bearer {pat}", "Accept": "application/vnd.github+json"},
                json={"ref": "main"},
                timeout=15,
            )
            rep = f"Dispatch: <b>{res.status_code}</b>"
        elif cmd == "/errors":
            errs = list(db.collection("scanner_logs").order_by("ts", direction=firestore.Query.DESCENDING).limit(10).stream())
            if not errs:
                rep = "No errors."
                send_text_or_doc(cid, rep)
            else:
                full_raw = "\n\n---\n\n".join([str((e.to_dict() or {}).get("msg", "")) for e in errs])
                short_html = "\n---\n".join([html.escape(str((e.to_dict() or {}).get("msg", ""))[:500]) for e in errs[:5]])
                if len(full_raw) > 3500:
                    send_text_or_doc(cid, "x" * 4000, raw_fallback=full_raw, filename="scanner_errors.txt")
                else:
                    send_text_or_doc(cid, short_html, raw_fallback=full_raw, filename="scanner_errors.txt")
            return {"ok": True}
        elif cmd == "/grep":
            if len(parts) < 2:
                rep = "Usage: <code>/grep confirm_signal_trade</code>"
            else:
                kw = raw_text.split(None, 1)[1].strip()
                code, _ = fetch_github_code()
                hits = [f"{i+1}: {ln}" for i, ln in enumerate(code.splitlines()) if kw in ln]
                raw_hits = "\n".join(hits[:60]) if hits else f"No matches for '{kw}'."
                rep = f"<b>Matches ({len(hits)}):</b>\n<pre>{html.escape(raw_hits[:3400])}</pre>"
                send_text_or_doc(cid, rep, raw_fallback=raw_hits, filename="grep_hits.txt")
                return {"ok": True}
        elif cmd == "/lines":
            if len(parts) < 3 or not parts[1].isdigit() or not parts[2].isdigit():
                rep = "Usage: <code>/lines 1420 1470</code>"
            else:
                s_ln, e_ln = max(1, int(parts[1])), int(parts[2])
                code, _ = fetch_github_code()
                all_lns = code.splitlines()
                snippet = "\n".join(f"{i+1}: {all_lns[i]}" for i in range(s_ln - 1, min(len(all_lns), e_ln)))
                rep = f"<b>Lines {s_ln}-{e_ln}:</b>\n<pre>{html.escape(snippet[:3400])}</pre>"
                send_text_or_doc(cid, rep, raw_fallback=snippet, filename=f"lines_{s_ln}_{e_ln}.txt")
                return {"ok": True}
        elif cmd == "/active":
            uid = resolve_uid(db)
            act_docs = list(db.collection("users").document(uid).collection("user_signals").where("status", "==", "ACTIVE").stream()) if uid else []
            if not act_docs:
                rep = "<b>Active trades:</b> 0"
            else:
                lines = []
                for ad in act_docs:
                    d = ad.to_dict() or {}
                    lines.append(f"• <b>{d.get('symbol')} {d.get('side')}</b> | Entry: <code>{d.get('entry')}</code> | SL: <code>{d.get('sl')}</code> | TP1: <code>{d.get('tp1')}</code>")
                rep = f"<b>Active Trades ({len(act_docs)}):</b>\n" + "\n".join(lines)
        elif cmd == "/patch":
            if "|||" not in raw_text:
                rep = "Usage: <code>/patch old_code ||| new_code</code>"
            else:
                body = raw_text.split(None, 1)[1]
                old_s, new_s = [x.strip() for x in body.split("|||", 1)]
                code, sha = fetch_github_code()
                if old_s not in code:
                    rep = "Patch failed: target snippet not found."
                else:
                    upd = code.replace(old_s, new_s, 1)
                    gh_res = push_code_to_github(upd, "Mobile /patch via Telegram", sha=sha)
                    rep = f"✅ Syntax verified & patched (<b>{gh_res.status_code}</b>). Auto-deploying Modal..."
        else:
            rep = "Cmds: /slots /open /audit /status /scan /backfill /errors /redeploy /getfile /pull /patch (or send .py with caption /upload)"

        send_text_or_doc(cid, rep)
    except SyntaxError as se:
        send_text_or_doc(
            allowed_cid,
            f"❌ <b>SyntaxError blocked push</b> (line {se.lineno}): <code>{html.escape(str(se.msg))}</code>",
        )
    except Exception as e:
        err_full = str(e)
        send_text_or_doc(
            allowed_cid,
            f"Webhook Err: <code>{html.escape(err_full[:3500])}</code>",
            raw_fallback=err_full,
            filename="webhook_error.txt",
        )
    return {"ok": True}



@app.function(region="ap", image=modal.Image.debian_slim().pip_install("fastapi[standard]", "firebase-admin", "pandas", "requests"), secrets=[modal.Secret.from_name("rupaiyya-firebase"), modal.Secret.from_name("rupaiyya-telegram")], timeout=60, scaledown_window=300)
@modal.fastapi_endpoint(method="POST")
async def confirm_signal_trade(request: __import__("importlib.util").util.find_spec("fastapi") and __import__("fastapi").Request or object):
    import os, json, firebase_admin
    from datetime import datetime, timezone
    from fastapi.responses import JSONResponse
    from firebase_admin import auth, credentials, firestore
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    auth_hdr = request.headers.get("authorization") or ""
    token = (auth_hdr.split(" ", 1)[1].strip() if auth_hdr.lower().startswith("bearer ") else "") or str(payload.get("id_token") or payload.get("token") or "").strip()
    if not token:
        return JSONResponse(status_code=401, content={"ok": False, "detail": "Missing Firebase ID token"})
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["SERVICE_ACCOUNT_JSON"])))
    db = firestore.client()
    try:
        decoded = auth.verify_id_token(token)
    except Exception as e:
        return JSONResponse(status_code=401, content={"ok": False, "detail": f"Invalid auth token: {e}"})
    uid = decoded["uid"]
    _cfg_snap = db.collection("config").document("trading").get()
    if _cfg_snap.exists:
        _p_uid = ((_cfg_snap.to_dict() or {}).get("primary_uid") or "").strip()
        if _p_uid:
            uid = _p_uid
    req_id = str(payload.get("signal_id") or payload.get("doc_id") or payload.get("id") or "").strip()
    if not req_id:
        return JSONResponse(status_code=400, content={"ok": False, "detail": "signal_id is required"})
    sig_ref = db.collection("signals").document(req_id)
    sig_snap = sig_ref.get()
    if not sig_snap.exists:
        q = list(db.collection("signals").where("signal_id", "==", req_id).limit(1).stream())
        if not q:
            return JSONResponse(status_code=404, content={"ok": False, "detail": f"Signal {req_id} not found"})
        sig_snap = q[0]
        sig_ref = sig_snap.reference
    sid = sig_snap.id
    user_ref = db.collection("users").document(uid)
    dec_ref = user_ref.collection("user_signals").document(sid)
    tx = db.transaction()
    @firestore.transactional
    def _commit(transaction):
        u_snap = user_ref.get(transaction=transaction)
        d_snap = dec_ref.get(transaction=transaction)
        s_snap = sig_ref.get(transaction=transaction)
        if not s_snap.exists:
            return 404, {"ok": False, "detail": "Signal not found"}
        sd = s_snap.to_dict() or {}
        if sd.get("global_status") != "OPEN":
            return 409, {"ok": False, "detail": f"Signal already {sd.get('global_status')}"}
        exp = sd.get("expires_at")
        now_utc = datetime.now(timezone.utc)
        if exp is not None:
            exp_dt = datetime.fromtimestamp(exp, tz=timezone.utc) if isinstance(exp, (int, float)) else (exp if exp.tzinfo else exp.replace(tzinfo=timezone.utc))
            if exp_dt <= now_utc:
                return 410, {"ok": False, "detail": "Signal expired"}
        if d_snap.exists:
            return 409, {"ok": False, "detail": "Already acted on this signal"}
        ud = u_snap.to_dict() or {}
        active_ids = list(ud.get("active_signal_ids") or [])
        if sid in active_ids:
            return 409, {"ok": False, "detail": "Signal already active"}
        cfg_snap = db.collection("config").document("trading").get(transaction=transaction)
        cfg_d = (cfg_snap.to_dict() if cfg_snap.exists else {}) or {}
        max_slots = int(cfg_d.get("max_concurrent_trades") or ud.get("max_concurrent_trades") or ud.get("max_slots") or 5)
        cur_active = max(len(active_ids), int(ud.get("active_trade_count") or ud.get("active_count") or 0))
        if cur_active >= max_slots:
            return 409, {"ok": False, "detail": f"All {max_slots} trade slots in use"}
        risk_pct = float(payload.get("user_risk_pct") or payload.get("risk_pct") or ud.get("risk_pct") or 1.0)
        if not (0.1 <= risk_pct <= 5.0):
            return 400, {"ok": False, "detail": "risk_pct out of bounds [0.1, 5.0]"}
        entry_px = float(payload.get("user_entry_price") or payload.get("entry_price") or sd.get("entry") or 0.0)
        transaction.set(dec_ref, {"signal_id": sid, "action": "CONFIRMED", "status": "ACTIVE", "action_at": firestore.SERVER_TIMESTAMP, "user_entry_price": entry_px, "user_risk_pct": risk_pct, "symbol": sd.get("symbol"), "base": sd.get("base"), "side": sd.get("side"), "entry": sd.get("entry"), "sl": sd.get("sl"), "tp1": sd.get("tp1"), "tp2": sd.get("tp2")})
        transaction.set(user_ref, {"active_signal_ids": firestore.ArrayUnion([sid]), "active_trade_count": cur_active + 1, "active_count": cur_active + 1, "confirmed_count": firestore.Increment(1), "updated_at": firestore.SERVER_TIMESTAMP}, merge=True)
        return 200, {"ok": True, "status": "CONFIRMED", "signal_id": sid, "active_trade_count": cur_active + 1, "max_concurrent_trades": max_slots}
    code, body = _commit(tx)
    return JSONResponse(status_code=code, content=body)