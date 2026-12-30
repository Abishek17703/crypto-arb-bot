#!/usr/bin/env python3
"""24/7 Cloud Dual-EMA + CHOP_IDIO 42-Coin 1h Breakout Scanner Daemon (AWS Tokyo EC2 -> S3 JSON).
Upgraded to blind-verified 4-slot Top-4 coil ranker + CHOP_IDIO Standby breakouts + 2-loss daily pause + 1-tap Full/Flat control.
"""
import concurrent.futures
import json
import math
import os
import subprocess
import time
import urllib.request
from datetime import datetime, timedelta, timezone

try:
    import boto3
except Exception:
    boto3 = None

BUCKET = os.environ.get("S3_BUCKET", "crypto-arb-bot-tokyo-bin-767579108352")
REGION = os.environ.get("AWS_REGION", "ap-northeast-1")
S3_KEY = "breakout-scanner-live.json"
CONTROL_KEY = "breakout-slot-control.json"
LOCAL_OUT = "/tmp/breakout-scanner-live.json"
IST = timezone(timedelta(hours=5, minutes=30))

# Master kill-switch (True = silence 100% of calls & alerts indefinitely until turned back on)
MASTER_PAUSE = True

# Blind-verified Fast-Eval Sweet Spot: 3 slots x $44 = $132 max batch risk on $5K Turbo eval (switch to 4 x $22.50 once funded)
MAX_SLOTS = 3
RISK_PER_TRADE_USD = 44.0

SCANNER_42_COINS = [
    "1000BONKUSDT", "1000FLOKIUSDT", "1000PEPEUSDT", "1000SHIBUSDT",
    "AAVEUSDT", "ADAUSDT", "ALGOUSDT", "APTUSDT", "ARBUSDT", "ATOMUSDT",
    "AVAXUSDT", "BCHUSDT", "BNBUSDT", "BTCUSDT", "CRVUSDT", "DOGEUSDT",
    "DOTUSDT", "ENAUSDT", "ETCUSDT", "ETHUSDT", "FILUSDT", "HBARUSDT",
    "INJUSDT", "JUPUSDT", "LDOUSDT", "LINKUSDT", "LTCUSDT", "NEARUSDT",
    "ONDOUSDT", "OPUSDT", "RENDERUSDT", "SOLUSDT", "STXUSDT", "SUIUSDT",
    "TAOUSDT", "TIAUSDT", "TRXUSDT", "UNIUSDT", "WIFUSDT", "WLDUSDT",
    "XRPUSDT", "ZECUSDT",
]

_S3_CLIENT = None
_PRESIGN_CACHE = {"url": "", "exp": 0.0}


def get_s3():
    global _S3_CLIENT
    if _S3_CLIENT is None and boto3 is not None:
        _S3_CLIENT = boto3.client("s3", region_name=REGION)
    return _S3_CLIENT


def get_control_put_url() -> str:
    now = time.time()
    if _PRESIGN_CACHE["url"] and now < _PRESIGN_CACHE["exp"]:
        return _PRESIGN_CACHE["url"]
    s3 = get_s3()
    if s3 is None:
        return ""
    try:
        url = s3.generate_presigned_url(
            "put_object",
            Params={"Bucket": BUCKET, "Key": CONTROL_KEY, "ContentType": "text/plain"},
            ExpiresIn=10800,
        )
        _PRESIGN_CACHE["url"] = url
        _PRESIGN_CACHE["exp"] = now + 1800
        return url
    except Exception:
        return ""


def read_slot_control() -> dict:
    """Read user's 1-tap Flat/Full toggle + tracked live trades from S3."""
    default = {"full": False, "paused": False, "ts": 0, "trades": []}
    s3 = get_s3()
    if s3 is not None:
        try:
            obj = s3.get_object(Bucket=BUCKET, Key=CONTROL_KEY)
            d = json.loads(obj["Body"].read().decode("utf-8"))
            if isinstance(d, dict):
                now_ms = int(time.time() * 1000)
                paused = bool(d.get("paused", False))
                full = True if paused else bool(d.get("full", False))
                ts = int(d.get("ts", 0))
                if (not paused) and full and ts > 0 and (now_ms - ts) > 48 * 3_600_000:
                    full = False
                raw_tr = d.get("trades", [])
                trades = []
                if isinstance(raw_tr, list):
                    for tr in raw_tr[:20]:
                        if not isinstance(tr, dict):
                            continue
                        ets = int(tr.get("entry_ts", 0))
                        if not tr.get("sym") or ets <= 0 or (now_ms - ets) > 7 * 86_400_000:
                            continue
                        trades.append(tr)
                return {"full": full, "paused": paused, "ts": ts, "trades": trades}
        except Exception:
            pass
    return default


def evaluate_user_trades(user_trades: list, raw_map: dict, live_map: dict, now_ms: int, closed_view: dict = None):
    """Auto-check user's taken trades against Binance 1h candles for TP, SL, 24h/48h max hold,
    and blind-verified CHOP_BO_RED (close red CHOP trade when opposite BO breakout fires)."""
    active_trades = []
    user_expired = []
    today_key = breakout_day_key(now_ms)
    user_sl_today = 0
    has_user_today = False

    opp_bo_side = 0
    if closed_view and closed_view.get("mode") == "BO" and closed_view.get("signal_active"):
        if closed_view.get("regime") == "LONG_ONLY":
            opp_bo_side = 1
        elif closed_view.get("regime") == "SHORT_ONLY":
            opp_bo_side = -1

    for tr in user_trades:
        sym = str(tr.get("sym", ""))
        coin = str(tr.get("coin", sym.replace("USDT", "")))
        side_str = str(tr.get("side", "LONG")).upper()
        tag = str(tr.get("tag", "BO")).upper()
        sd = 1 if side_str == "LONG" else -1
        ep = float(tr.get("entry", 0.0))
        sl = float(tr.get("sl", 0.0))
        tp = float(tr.get("tp", 0.0))
        entry_ts = int(tr.get("entry_ts", 0))
        tid = str(tr.get("id", f"{sym}_{entry_ts}"))
        if ep <= 0 or sl <= 0 or tp <= 0 or entry_ts <= 0:
            continue

        px_div = 1000.0 if sym.startswith("1000") else 1.0
        ks = raw_map.get(sym, [])
        status = "OPEN"
        exit_day = None
        for k in ks:
            k_open = int(k[0])
            # Only check bars starting at or after the signal close bar
            if k_open + 3_600_000 <= entry_ts or k_open < entry_ts - 60_000:
                continue
            hi = float(k[2]) / px_div
            lo = float(k[3]) / px_div
            hit_sl = (lo <= sl) if sd == 1 else (hi >= sl)
            hit_tp = (hi >= tp) if sd == 1 else (lo <= tp)
            if hit_sl:
                status = "SL"
                exit_day = breakout_day_key(k_open + 3_600_000)
                break
            if hit_tp:
                status = "TP"
                exit_day = breakout_day_key(k_open + 3_600_000)
                break

        if status == "SL":
            if exit_day == today_key:
                user_sl_today += 1
                has_user_today = True
            continue
        if status == "TP":
            if exit_day == today_key:
                has_user_today = True
            continue

        has_user_today = True
        max_hold_h = 24.0 if tag == "CHOP" else 48.0
        age_h = max(0.0, (now_ms - entry_ts) / 3_600_000.0)
        lp = live_map.get(sym, ep * px_div) / px_div
        pnl_pct = ((lp - ep) / max(ep, 1e-12)) * 100.0 * sd
        sl_pct_val = max(0.1, abs(ep - sl) / max(ep, 1e-12) * 100.0)
        risk_u = float(tr.get("risk_usd", RISK_PER_TRADE_USD))
        pnl_usd = (pnl_pct / sl_pct_val) * risk_u
        flip_close = (tag == "CHOP" and opp_bo_side == -sd and pnl_pct < 0.0)
        reason = "OPP_BO_FLIP" if flip_close else (f"MAX_HOLD_{int(max_hold_h)}H" if age_h >= max_hold_h else "")
        item = {
            "id": tid,
            "sym": sym,
            "coin": coin,
            "side": side_str,
            "tag": tag,
            "max_hold_h": int(max_hold_h),
            "entry": ep,
            "sl": sl,
            "tp": tp,
            "risk_usd": round(risk_u, 2),
            "sl_pct": round(sl_pct_val, 2),
            "entry_str": fmt_px(ep),
            "live_str": fmt_px(lp),
            "sl_str": fmt_px(sl),
            "tp_str": fmt_px(tp),
            "entry_ts": entry_ts,
            "entry_ist": fmt_ist(entry_ts),
            "age_h": round(age_h, 1),
            "hours_left": round(max(0.0, max_hold_h - age_h), 1),
            "pnl_pct": round(pnl_pct, 2),
            "pnl_usd": round(pnl_usd, 2),
            "reason": reason,
            "user_tracked": True,
        }
        if age_h >= max_hold_h or flip_close:
            user_expired.append(item)
        else:
            active_trades.append(item)

    return active_trades, user_expired, user_sl_today, has_user_today


def fmt_ist(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).astimezone(IST).strftime("%d %b %H:%M IST")


def fmt_px(p: float) -> str:
    if p >= 1000:
        return f"{p:.1f}"
    if p >= 10:
        return f"{p:.3f}"
    if p >= 0.1:
        return f"{p:.4f}"
    if p >= 0.001:
        return f"{p:.6f}"
    return f"{p:.8f}"


def fetch_klines(sym: str):
    lim = 400 if sym == "BTCUSDT" else 120
    url = f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1h&limit={lim}"
    req = urllib.request.Request(url, headers={"User-Agent": "BreakoutCloudScanner/2.0"})
    try:
        with urllib.request.urlopen(req, timeout=6) as r:
            data = json.loads(r.read().decode("utf-8"))
            if isinstance(data, list) and len(data) >= 60:
                return sym, data
    except Exception:
        pass
    return sym, None


def ema_arr(vals, period: int):
    k = 2.0 / (period + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def ema_last(vals, period: int) -> float:
    return ema_arr(vals, period)[-1]


def breakout_day_key(ms: int) -> int:
    """Breakout daily loss limit resets at 00:30 UTC (06:00 IST)."""
    return (ms - 1_800_000) // 86_400_000


def eval_bar(ks, idx: int, e20_val: float = 0.0, e50_val: float = 0.0):
    if idx < 21 or idx >= len(ks):
        return None
    hi20 = max(float(ks[k][2]) for k in range(idx - 20, idx))
    lo20 = min(float(ks[k][3]) for k in range(idx - 20, idx))
    v_avg = sum(float(ks[k][7]) for k in range(idx - 20, idx)) / 20.0
    qv = float(ks[idx][7])
    bv = float(ks[idx][10])
    vr = qv / max(v_avg, 1e-9)
    dl = (2.0 * bv - qv) / max(qv, 1e-9)
    tr_sum = 0.0
    for k in range(idx - 14, idx):
        h, l = float(ks[k][2]), float(ks[k][3])
        pc = float(ks[k - 1][4]) if k > 0 else float(ks[k][4])
        tr_sum += max(h - l, abs(h - pc), abs(l - pc))
    atr14 = tr_sum / 14.0
    cl = float(ks[idx][4])
    ap = atr14 / max(cl, 1e-9)
    sl_pct = max(0.025, min(0.08, 3.0 * ap))
    side = 1 if (cl > hi20 and dl >= 0.05) else (-1 if (cl < lo20 and dl <= -0.05) else 0)
    # Blind-verified CHOP_IDIO check (Standby high-conviction coin breakout: vr>=2.0, |dl|>=12%, EMA20/50 aligned)
    idio_side = 0
    if e20_val > 0 and e50_val > 0 and vr >= 2.0:
        if cl > hi20 and dl >= 0.12 and e20_val > e50_val:
            idio_side = 1
        elif cl < lo20 and dl <= -0.12 and e20_val < e50_val:
            idio_side = -1
    score = math.log1p(qv) * abs(dl)
    return {
        "cl": cl, "hi20": hi20, "lo20": lo20, "vr": vr, "dl": dl,
        "sl_pct": sl_pct, "side": side, "idio_side": idio_side,
        "score": score, "ts": int(ks[idx][0]),
        "dist_hi": (cl / hi20 - 1.0) * 100.0, "dist_lo": (cl / lo20 - 1.0) * 100.0,
    }


def track_history(btc_ks, raw_map, ema_map, user_full_ts: int):
    """Replay last 72h ONLY for:
    1) 48h expiry close alerts (if user marked Full around a batch, or tracked batch hits 48h)
    2) 2-loss daily pause (counts today's stop-outs since 00:30 UTC reset).
    NEVER blocks fresh entries solely from missed overnight trades when user is Flat!
    """
    idx_map = {s: {int(k[0]): i for i, k in enumerate(ks)} for s, ks in raw_map.items()}
    btc_c = [float(x[4]) for x in btc_ks]
    e48 = ema_arr(btc_c, 48)
    e160 = ema_arr(btc_c, 160)
    open_pos = []
    expired_48h = []
    today_key = breakout_day_key(int(time.time() * 1000))
    today_sl_count = 0
    start_bi = max(165, len(btc_ks) - 72)

    for bi in range(start_bi, len(btc_ks)):
        t = int(btc_ks[bi][0])
        is_live = (bi == len(btc_ks) - 1)
        is_closed_bar = (bi == len(btc_ks) - 2)
        bar_day = breakout_day_key(t + 3_600_000)

        still = []
        for p in open_pos:
            ks = raw_map.get(p["sym"])
            idx = idx_map.get(p["sym"], {}).get(t)
            if ks is None or idx is None:
                still.append(p)
                continue
            hi, lo = float(ks[idx][2]), float(ks[idx][3])
            held = (t - p["entry_t"]) // 3_600_000
            hit_sl = (lo <= p["sl"]) if p["side"] == 1 else (hi >= p["sl"])
            hit_tp = (hi >= p["tp"]) if p["side"] == 1 else (lo <= p["tp"])
            mhold = 24 if p.get("tag") == "CHOP" else 48
            if hit_sl:
                if bar_day == today_key:
                    today_sl_count += 1
            elif hit_tp:
                pass
            elif not is_live and held >= mhold:
                if is_closed_bar:
                    raw_c = p["sym"].replace("USDT", "")
                    expired_48h.append({
                        "coin": raw_c[4:] if raw_c.startswith("1000") else raw_c,
                        "side": "LONG" if p["side"] == 1 else "SHORT",
                        "tag": p.get("tag", "BO"),
                        "reason": f"MAX_HOLD_{mhold}H",
                        "entry_ist": fmt_ist(p["entry_t"] + 3_600_000),
                    })
            else:
                still.append(p)
        open_pos = still

        if is_live:
            break

        px = btc_c[bi]
        reg = 1 if (px > e48[bi] > e160[bi]) else (-1 if (px < e48[bi] < e160[bi]) else 0)
        cands = []
        if reg != 0:
            for s, ks in raw_map.items():
                idx = idx_map[s].get(t)
                if idx is None or idx < 55:
                    continue
                ev = eval_bar(ks, idx, ema_map[s][0][idx], ema_map[s][1][idx])
                if ev and ev["side"] == reg and ev["vr"] >= 1.2:
                    ev["sym"] = s
                    cands.append(ev)
            if len(cands) < 3:
                cands = []
        else:
            for s, ks in raw_map.items():
                idx = idx_map[s].get(t)
                if idx is None or idx < 55:
                    continue
                ev = eval_bar(ks, idx, ema_map[s][0][idx], ema_map[s][1][idx])
                if ev and ev["idio_side"] != 0:
                    ev["sym"] = s
                    ev["side"] = ev["idio_side"]
                    cands.append(ev)
            if len(cands) < 2:
                cands = []

        if not cands:
            continue
        held_syms = {p["sym"] for p in open_pos}
        cands.sort(key=lambda x: (x["sl_pct"], -x["score"]))
        for c in cands:
            if c["sym"] in held_syms or len(open_pos) >= MAX_SLOTS:
                continue
            ep, sp, sd = c["cl"], c["sl_pct"], c["side"]
            sl = ep * (1.0 - sp) if sd == 1 else ep * (1.0 + sp)
            tp = ep * (1.0 + sp * 1.2) if sd == 1 else ep * (1.0 - sp * 1.2)
            open_pos.append({
                "sym": c["sym"], "side": sd, "entry": ep,
                "sl": sl, "tp": tp, "entry_t": t,
                "tag": "BO" if reg != 0 else "CHOP",
            })
            held_syms.add(c["sym"])

    return open_pos, expired_48h, today_sl_count


def format_order(r: dict, live_px: float, risk_usd: float = RISK_PER_TRADE_USD, tag: str = "BO") -> dict:
    raw_coin = r["sym"].replace("USDT", "")
    px_div = 1000.0 if raw_coin.startswith("1000") else 1.0
    coin = raw_coin[4:] if raw_coin.startswith("1000") else raw_coin
    ep = r["cl"] / px_div
    lp = live_px / px_div
    sd = ep * r["sl_pct"]
    is_long = r["side"] == 1
    sl = ep - sd if is_long else ep + sd
    tp = ep + sd * 1.2 if is_long else ep - sd * 1.2
    notional = risk_usd / r["sl_pct"]
    qty = notional / max(ep, 1e-12)
    drift_pct = ((lp - ep) / max(ep, 1e-12)) * 100.0 * (1.0 if is_long else -1.0)
    return {
        "sym": r["sym"],
        "coin": coin,
        "side": "LONG" if is_long else "SHORT",
        "tag": tag,
        "entry": ep,
        "entry_str": fmt_px(ep),
        "live": lp,
        "live_str": fmt_px(lp),
        "drift_pct": round(drift_pct, 2),
        "sl": sl,
        "sl_str": fmt_px(sl),
        "tp": tp,
        "tp_str": fmt_px(tp),
        "sl_pct": round(r["sl_pct"] * 100.0, 2),
        "tp_pct": round(r["sl_pct"] * 120.0, 2),
        "notional_15": round(notional, 1),
        "qty_15": round(qty, 4) if qty < 10 else (round(qty, 2) if qty < 1000 else round(qty, 0)),
        "risk_usd": risk_usd,
        "vr": round(r["vr"], 2),
        "dl_pct": round(r["dl"] * 100.0, 1),
        "score": round(r["score"], 2),
    }


def scan_once(risk_usd: float = RISK_PER_TRADE_USD) -> dict:
    raw_map = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=14) as ex:
        for sym, data in ex.map(fetch_klines, SCANNER_42_COINS):
            if data is not None:
                raw_map[sym] = data

    btc_ks = raw_map.get("BTCUSDT")
    if not btc_ks or len(btc_ks) < 170:
        return {"ok": False, "error": "BTC klines unavailable"}

    live_map = {s: float(ks[-1][4]) for s, ks in raw_map.items()}
    ema_map = {}
    for s, ks in raw_map.items():
        cl_arr = [float(k[4]) for k in ks]
        ema_map[s] = (ema_arr(cl_arr, 20), ema_arr(cl_arr, 50))

    now_sec = int(time.time())
    now_ms = now_sec * 1000
    ctrl = read_slot_control()
    master_paused = MASTER_PAUSE or bool(ctrl.get("paused", False))
    user_full_manual = True if master_paused else bool(ctrl.get("full", False))
    open_tracked, sim_expired_48h, sim_sl_today = track_history(btc_ks, raw_map, ema_map, int(ctrl.get("ts", 0)))

    def build_view(offset: int, held_syms_f: set, slots_left_f: int) -> dict:
        btc_sub = btc_ks[:len(btc_ks) + offset + 1]
        btc_closes = [float(x[4]) for x in btc_sub]
        btc_px = btc_closes[-1]
        e48 = ema_last(btc_closes, 48)
        e160 = ema_last(btc_closes, 160)
        if btc_px > e48 > e160:
            regime, need_side = "LONG_ONLY", 1
        elif btc_px < e48 < e160:
            regime, need_side = "SHORT_ONLY", -1
        else:
            regime, need_side = "CHOP_NO_TRADE", 0

        bar_open_ms = int(btc_sub[-1][0])
        bar_close_ms = bar_open_ms + 3_600_000
        aligned = []
        near = []
        mode_tag = "BO"
        for sym, ks in raw_map.items():
            idx = len(ks) + offset
            if idx < 55:
                continue
            ev = eval_bar(ks, idx, ema_map[sym][0][idx], ema_map[sym][1][idx])
            if not ev:
                continue
            ev["sym"] = sym
            if need_side != 0:
                if ev["side"] == need_side and ev["vr"] >= 1.2:
                    aligned.append(ev)
                elif need_side == 1:
                    near.append((abs(ev["dist_hi"]), ev))
                elif need_side == -1:
                    near.append((abs(ev["dist_lo"]), ev))
            else:
                # CHOP_IDIO Standby high-conviction coin breakouts
                if ev["idio_side"] != 0:
                    ev["side"] = ev["idio_side"]
                    aligned.append(ev)
                else:
                    d_min = min(abs(ev["dist_hi"]), abs(ev["dist_lo"]))
                    near.append((d_min, ev))

        aligned.sort(key=lambda x: (x["sl_pct"], -x["score"]))
        near.sort(key=lambda x: x[0])

        min_need = 3 if need_side != 0 else 2
        if need_side == 0:
            mode_tag = "CHOP"
        sig_ok = (len(aligned) >= min_need)
        fresh_aligned = [r for r in aligned if r["sym"] not in held_syms_f]
        take_n = min(MAX_SLOTS, slots_left_f) if slots_left_f > 0 else MAX_SLOTS
        orders = [format_order(r, live_map.get(r["sym"], r["cl"]), risk_usd, mode_tag) for r in fresh_aligned[:take_n]] if sig_ok else []
        watchlist = [
            {
                "coin": (r["sym"].replace("USDT", "")[4:] if r["sym"].startswith("1000") else r["sym"].replace("USDT", "")),
                "sym": r["sym"],
                "price_str": fmt_px(r["cl"] / (1000.0 if r["sym"].startswith("1000") else 1.0)),
                "trigger_str": fmt_px((r["hi20"] if (need_side == 1 or (need_side == 0 and abs(r["dist_hi"]) <= abs(r["dist_lo"]))) else r["lo20"]) / (1000.0 if r["sym"].startswith("1000") else 1.0)),
                "dist_pct": round(r["dist_hi"] if need_side == 1 else (r["dist_lo"] if need_side == -1 else min(r["dist_hi"], r["dist_lo"], key=abs)), 2),
                "vr": round(r["vr"], 2),
                "dl_pct": round(r["dl"] * 100.0, 1),
            }
            for _, r in near[:6]
        ]
        return {
            "regime": regime,
            "mode": mode_tag,
            "btc_px": round(btc_px, 1),
            "ema48": round(e48, 1),
            "ema160": round(e160, 1),
            "bar_open_ms": bar_open_ms,
            "bar_close_ms": bar_close_ms,
            "bar_close_ist": fmt_ist(bar_close_ms),
            "aligned_cnt": len(aligned),
            "signal_active": sig_ok,
            "orders": orders,
            "watchlist": watchlist,
        }

    # Build preliminary closed view so evaluate_user_trades knows if an opposite BO breakout just fired
    closed_pre = build_view(-2, set(), MAX_SLOTS)
    active_trades, user_expired, user_sl_today, has_user_today = evaluate_user_trades(
        ctrl.get("trades", []), raw_map, live_map, now_ms, closed_view=closed_pre
    )

    # Use user's real tracked trades when present; fall back to simulated safety net when empty
    active_count = len(active_trades) + len(user_expired)
    held_syms = {t["sym"] for t in active_trades} | {t["sym"] for t in user_expired}
    slots_left = 0 if user_full_manual else max(0, MAX_SLOTS - active_count)
    user_full = user_full_manual or (slots_left == 0)
    today_sl_count = user_sl_today if (has_user_today or active_count > 0) else sim_sl_today
    daily_paused = (today_sl_count >= 2)
    expired_48h = [] if master_paused else (user_expired if user_expired else (sim_expired_48h if active_count == 0 else []))

    sec_into_hr = now_sec % 3600
    secs_to_close = 3600 - sec_into_hr
    hr_bucket = now_sec // 3600
    closed = build_view(-2, held_syms, slots_left)
    developing = build_view(-1, held_syms, slots_left)

    # Entries allowed ONLY when slots are open AND 2-loss daily pause is NOT triggered!
    entries_allowed = (not user_full) and (not daily_paused) and (slots_left > 0)
    closed_fire = entries_allowed and closed["signal_active"] and len(closed["orders"]) > 0
    dev_fire = entries_allowed and developing["signal_active"] and len(developing["orders"]) > 0

    # Alert event logic for Android APK:
    # 1) User-tracked 24h/48h expired or OPP_BO_FLIP trades ALWAYS ring immediately & re-ring hourly until marked Closed!
    # 2) New confirmed entries & 1-min warnings ring only when slots are free and not paused.
    alert_event = None
    if master_paused:
        alert_event = None
    elif user_expired:
        exp_coins = sorted(x["coin"] for x in user_expired)
        exp_txt = ", ".join(exp_coins)
        has_flip = any(x.get("reason") == "OPP_BO_FLIP" for x in user_expired)
        reason_lbl = "FLIP" if has_flip else ("24H" if any(x.get("max_hold_h") == 24 for x in user_expired) else "48H")
        body_txt = (
            f"Opposite BTC breakout — close red CHOP ({exp_txt}) at market & tap Closed"
            if has_flip
            else f"Max hold reached ({reason_lbl}) — close {exp_txt} at market & tap Closed"
        )
        alert_event = {
            "id": f"close_{reason_lbl.lower()}_{'_'.join(exp_coins)}_{hr_bucket}",
            "kind": "close_flip" if has_flip else "close_48h",
            "title": f"CLOSE NOW ({reason_lbl}): {exp_txt}",
            "body": body_txt,
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": len(user_expired),
            "coins": exp_coins,
        }
    elif expired_48h and closed_fire and sec_into_hr <= 900:
        exp_txt = ", ".join(x["coin"] for x in expired_48h)
        new_txt = ", ".join(o["coin"] for o in closed["orders"][:slots_left])
        alert_event = {
            "id": f"close_and_open_{closed['bar_open_ms']}",
            "kind": "close_and_open",
            "title": f"CLOSE 48H + NEW TRADES",
            "body": f"Close: {exp_txt} | Open: {new_txt}",
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": closed["aligned_cnt"],
            "coins": [x["coin"] for x in expired_48h] + [o["coin"] for o in closed["orders"][:slots_left]],
        }
    elif expired_48h and sec_into_hr <= 900:
        exp_txt = ", ".join(x["coin"] for x in expired_48h)
        alert_event = {
            "id": f"close48h_{closed['bar_open_ms']}",
            "kind": "close_48h",
            "title": f"CLOSE NOW (48H): {exp_txt}",
            "body": f"48h max hold reached — close {exp_txt} at market",
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": len(expired_48h),
            "coins": [x["coin"] for x in expired_48h],
        }
    elif closed_fire and sec_into_hr <= 900:
        coins_txt = ", ".join(o["coin"] for o in closed["orders"][:slots_left])
        side_lbl = "CHOP BREAK" if closed["mode"] == "CHOP" else ("SHORT" if closed["regime"] == "SHORT_ONLY" else "LONG")
        alert_event = {
            "id": f"closed_{closed['bar_open_ms']}",
            "kind": "confirmed_close",
            "title": f"EXECUTE NOW: {len(closed['orders'])} {side_lbl}",
            "body": f"{closed['bar_close_ist']} | {coins_txt} (Risk ${risk_usd:.2f} each)",
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": closed["aligned_cnt"],
            "coins": [o["coin"] for o in closed["orders"][:slots_left]],
        }
    elif dev_fire and 3515 <= sec_into_hr <= 3599:
        coins_txt = ", ".join(o["coin"] for o in developing["orders"][:slots_left])
        side_lbl = "CHOP BREAK" if developing["mode"] == "CHOP" else ("SHORT" if developing["regime"] == "SHORT_ONLY" else "LONG")
        alert_event = {
            "id": f"preclose_{developing['bar_open_ms']}",
            "kind": "preclose_1m",
            "title": f"1-MIN WARNING: {len(developing['orders'])} {side_lbl}",
            "body": f"Closes at {developing['bar_close_ist']} | {coins_txt}",
            "bar_open_ms": developing["bar_open_ms"],
            "bar_close_ist": developing["bar_close_ist"],
            "regime": developing["regime"],
            "aligned_cnt": developing["aligned_cnt"],
            "coins": [o["coin"] for o in developing["orders"][:slots_left]],
        }

    return {
        "ok": True,
        "host": "AWS Tokyo EC2 (24/7 Cloud)",
        "strategy": "BO 48h + CHOP 24h + Flip Close (3s x $44 Fast Eval + 2-Loss Pause)",
        "max_slots": MAX_SLOTS,
        "slots_left": slots_left,
        "risk_usd": risk_usd,
        "ts_ms": now_ms,
        "updated_ist": fmt_ist(now_ms),
        "secs_to_close": secs_to_close,
        "coins_scanned": len(raw_map),
        "user_full": user_full,
        "user_full_manual": user_full_manual,
        "slots_full": user_full,
        "daily_paused": daily_paused,
        "today_sl_count": today_sl_count,
        "slotControlUrl": get_control_put_url(),
        "active_trades": active_trades,
        "open_risk_usd": round(sum(t.get("risk_usd", RISK_PER_TRADE_USD) for t in active_trades + user_expired), 2),
        "open_pnl_usd": round(sum(t.get("pnl_usd", 0.0) for t in active_trades + user_expired), 2),
        "expired_48h": expired_48h,
        "closed": closed,
        "developing": developing,
        "alert_event": alert_event,
    }


def publish_s3(payload: dict):
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    tmp = LOCAL_OUT + ".tmp"
    with open(tmp, "wb") as f:
        f.write(body)
    os.replace(tmp, LOCAL_OUT)
    s3 = get_s3()
    if s3 is not None:
        s3.put_object(
            Bucket=BUCKET,
            Key=S3_KEY,
            Body=body,
            ContentType="application/json",
            CacheControl="no-store, no-cache, must-revalidate, max-age=0",
        )
        return
    subprocess.run(
        [
            "aws", "s3", "cp", LOCAL_OUT, f"s3://{BUCKET}/{S3_KEY}",
            "--region", REGION,
            "--content-type", "application/json",
            "--cache-control", "no-store, no-cache, must-revalidate, max-age=0",
            "--quiet",
        ],
        timeout=25,
        check=True,
    )


def main():
    print("=== 24/7 Cloud BO + CHOP_IDIO (4-Slot + 2-Loss Pause) Scanner STARTED ===", flush=True)
    last_log = 0
    while True:
        t0 = time.time()
        try:
            res = scan_once(RISK_PER_TRADE_USD)
            if res.get("ok"):
                publish_s3(res)
                if t0 - last_log >= 60 or res.get("alert_event"):
                    cl = res["closed"]
                    dv = res["developing"]
                    print(
                        f"[{res['updated_ist']}] BTC={dv['btc_px']} reg={dv['regime']} "
                        f"full={res['user_full']} sl_day={res['today_sl_count']} "
                        f"closed={cl['aligned_cnt']} dev={dv['aligned_cnt']} alert={bool(res.get('alert_event'))}",
                        flush=True,
                    )
                    last_log = t0
        except Exception as e:
            print(f"[ERR] {e}", flush=True)

        now_s = time.time()
        sec_in_hr = now_s % 3600
        if 3510 <= sec_in_hr or sec_in_hr <= 35:
            sleep_s = 6.0
        else:
            sleep_s = max(5.0, 15.0 - (time.time() - t0))
        time.sleep(sleep_s)


if __name__ == "__main__":
    main()
