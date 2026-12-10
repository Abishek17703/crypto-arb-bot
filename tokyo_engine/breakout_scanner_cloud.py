#!/usr/bin/env python3
"""24/7 Cloud Dual-EMA 42-Coin 1h Breakout Scanner Daemon (AWS Tokyo EC2 -> S3 JSON)."""
import concurrent.futures
import json
import math
import os
import subprocess
import time
import urllib.request
from datetime import datetime, timedelta, timezone

BUCKET = os.environ.get("S3_BUCKET", "crypto-arb-bot-tokyo-bin-767579108352")
REGION = os.environ.get("AWS_REGION", "ap-northeast-1")
S3_KEY = "breakout-scanner-live.json"
LOCAL_OUT = "/tmp/breakout-scanner-live.json"
IST = timezone(timedelta(hours=5, minutes=30))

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
    lim = 400 if sym == "BTCUSDT" else 100
    url = f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1h&limit={lim}"
    req = urllib.request.Request(url, headers={"User-Agent": "BreakoutCloudScanner/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=6) as r:
            data = json.loads(r.read().decode("utf-8"))
            if isinstance(data, list) and len(data) >= 25:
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


def track_active_slots(btc_ks, raw_map):
    """Deterministically replay the last 72h to track still-open positions (TP/SL/48h)."""
    idx_map = {s: {int(k[0]): i for i, k in enumerate(ks)} for s, ks in raw_map.items()}
    btc_c = [float(x[4]) for x in btc_ks]
    e48 = ema_arr(btc_c, 48)
    e160 = ema_arr(btc_c, 160)
    open_pos = []
    open_before_closed = []
    expired_48h = []
    start_bi = max(165, len(btc_ks) - 72)

    for bi in range(start_bi, len(btc_ks)):
        t = int(btc_ks[bi][0])
        is_live = (bi == len(btc_ks) - 1)
        is_closed_bar = (bi == len(btc_ks) - 2)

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
            if not hit_sl and not hit_tp and (not is_live and held >= 48):
                if is_closed_bar:
                    raw_c = p["sym"].replace("USDT", "")
                    expired_48h.append({
                        "coin": raw_c[4:] if raw_c.startswith("1000") else raw_c,
                        "side": "LONG" if p["side"] == 1 else "SHORT",
                        "entry_ist": fmt_ist(p["entry_t"] + 3_600_000),
                    })
            elif not (hit_sl or hit_tp):
                still.append(p)
        open_pos = still

        if is_closed_bar:
            open_before_closed = list(open_pos)
        if is_live:
            break

        px = btc_c[bi]
        reg = 1 if (px > e48[bi] > e160[bi]) else (-1 if (px < e48[bi] < e160[bi]) else 0)
        if reg == 0:
            continue

        cands = []
        for s, ks in raw_map.items():
            idx = idx_map[s].get(t)
            if idx is None:
                continue
            ev = eval_bar(ks, idx)
            if ev and ev["side"] == reg and ev["vr"] >= 1.2:
                ev["sym"] = s
                cands.append(ev)
        if len(cands) < 3:
            continue

        held_syms = {p["sym"] for p in open_pos}
        same_dir = sum(1 for p in open_pos if p["side"] == reg)
        cands.sort(key=lambda x: (x["sl_pct"], -x["score"]))
        for c in cands:
            if c["sym"] in held_syms or same_dir >= 5 or len(open_pos) >= 12:
                continue
            ep, sp, sd = c["cl"], c["sl_pct"], c["side"]
            sl = ep * (1.0 - sp) if sd == 1 else ep * (1.0 + sp)
            tp = ep * (1.0 + sp * 1.2) if sd == 1 else ep * (1.0 - sp * 1.2)
            open_pos.append({
                "sym": c["sym"], "side": sd, "entry": ep,
                "sl": sl, "tp": tp, "entry_t": t,
            })
            held_syms.add(c["sym"])
            same_dir += 1

    return open_before_closed, open_pos, expired_48h


def eval_bar(ks, idx: int):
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
    score = math.log1p(qv) * abs(dl)
    return {
        "cl": cl, "hi20": hi20, "lo20": lo20, "vr": vr, "dl": dl,
        "sl_pct": sl_pct, "side": side, "score": score, "ts": int(ks[idx][0]),
        "dist_hi": (cl / hi20 - 1.0) * 100.0, "dist_lo": (cl / lo20 - 1.0) * 100.0,
    }


def format_order(r: dict, live_px: float, risk_usd: float = 15.0) -> dict:
    raw_coin = r["sym"].replace("USDT", "")
    # Breakout lists 1000-prefixed Binance futures (1000FLOKI, 1000PEPE, 1000SHIB, 1000BONK) at 1x price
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
        "vr": round(r["vr"], 2),
        "dl_pct": round(r["dl"] * 100.0, 1),
        "score": round(r["score"], 2),
    }


def scan_once(risk_usd: float = 15.0) -> dict:
    raw_map = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=14) as ex:
        for sym, data in ex.map(fetch_klines, SCANNER_42_COINS):
            if data is not None:
                raw_map[sym] = data

    btc_ks = raw_map.get("BTCUSDT")
    if not btc_ks or len(btc_ks) < 170:
        return {"ok": False, "error": "BTC klines unavailable"}

    live_map = {s: float(ks[-1][4]) for s, ks in raw_map.items()}
    open_before_closed, open_now, expired_48h = track_active_slots(btc_ks, raw_map)

    def build_view(offset: int, active_pos: list) -> dict:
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
        for sym, ks in raw_map.items():
            idx = len(ks) + offset
            ev = eval_bar(ks, idx)
            if not ev:
                continue
            ev["sym"] = sym
            if need_side != 0 and ev["side"] == need_side and ev["vr"] >= 1.2:
                aligned.append(ev)
            elif need_side == 1:
                near.append((abs(ev["dist_hi"]), ev))
            elif need_side == -1:
                near.append((abs(ev["dist_lo"]), ev))

        # Top-5 ranker: tightest stop-loss % (calm volatility-compression breakouts), tie-break by score
        aligned.sort(key=lambda x: (x["sl_pct"], -x["score"]))
        near.sort(key=lambda x: x[0])

        held_syms = {p["sym"] for p in active_pos}
        same_dir_open = sum(1 for p in active_pos if p["side"] == need_side) if need_side != 0 else 0
        slots_free = max(0, min(5 - same_dir_open, 12 - len(active_pos))) if need_side != 0 else 0
        eligible = [r for r in aligned if r["sym"] not in held_syms]
        orders = [format_order(r, live_map.get(r["sym"], r["cl"]), risk_usd) for r in eligible[:slots_free]]
        watchlist = [
            {
                "coin": r["sym"].replace("USDT", ""),
                "sym": r["sym"],
                "price_str": fmt_px(r["cl"]),
                "trigger_str": fmt_px(r["hi20"] if need_side == 1 else r["lo20"]),
                "dist_pct": round(r["dist_hi"] if need_side == 1 else r["dist_lo"], 2),
                "vr": round(r["vr"], 2),
                "dl_pct": round(r["dl"] * 100.0, 1),
            }
            for _, r in near[:6]
        ]
        return {
            "regime": regime,
            "btc_px": round(btc_px, 1),
            "ema48": round(e48, 1),
            "ema160": round(e160, 1),
            "bar_open_ms": bar_open_ms,
            "bar_close_ms": bar_close_ms,
            "bar_close_ist": fmt_ist(bar_close_ms),
            "aligned_cnt": len(aligned),
            "slots_open": same_dir_open,
            "slots_free": slots_free,
            "signal_active": (need_side != 0 and len(aligned) >= 3 and len(orders) > 0),
            "orders": orders,
            "watchlist": watchlist,
        }

    now_sec = int(time.time())
    now_ms = now_sec * 1000
    sec_into_hr = now_sec % 3600
    secs_to_close = 3600 - sec_into_hr
    closed = build_view(-2, open_before_closed)
    developing = build_view(-1, open_now)

    # Alert event logic for Android APK (entries + 48h expiry close calls; silenced >15m past close)
    alert_event = None
    if expired_48h and closed["signal_active"] and sec_into_hr <= 900:
        exp_txt = ", ".join(x["coin"] for x in expired_48h)
        new_txt = ", ".join(o["coin"] for o in closed["orders"][:5])
        side_lbl = "SHORT" if closed["regime"] == "SHORT_ONLY" else "LONG"
        alert_event = {
            "id": f"close_and_open_{closed['bar_open_ms']}",
            "kind": "close_and_open",
            "title": f"CLOSE 48H + NEW {side_lbl}",
            "body": f"Close: {exp_txt} | Open: {new_txt}",
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": closed["aligned_cnt"],
            "coins": [x["coin"] for x in expired_48h] + [o["coin"] for o in closed["orders"][:5]],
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
    elif closed["signal_active"] and sec_into_hr <= 900:
        coins_txt = ", ".join(o["coin"] for o in closed["orders"][:5])
        side_lbl = "SHORT" if closed["regime"] == "SHORT_ONLY" else "LONG"
        alert_event = {
            "id": f"closed_{closed['bar_open_ms']}",
            "kind": "confirmed_close",
            "title": f"EXECUTE NOW: {len(closed['orders'])} NEW {side_lbl}",
            "body": f"{closed['bar_close_ist']} | {coins_txt} (Risk $15 each)",
            "bar_open_ms": closed["bar_open_ms"],
            "bar_close_ist": closed["bar_close_ist"],
            "regime": closed["regime"],
            "aligned_cnt": closed["aligned_cnt"],
            "coins": [o["coin"] for o in closed["orders"][:5]],
        }
    elif developing["signal_active"] and 3515 <= sec_into_hr <= 3599:
        coins_txt = ", ".join(o["coin"] for o in developing["orders"][:5])
        side_lbl = "SHORT" if developing["regime"] == "SHORT_ONLY" else "LONG"
        alert_event = {
            "id": f"preclose_{developing['bar_open_ms']}",
            "kind": "preclose_1m",
            "title": f"1-MIN WARNING: {len(developing['orders'])} NEW {side_lbl}",
            "body": f"Closes at {developing['bar_close_ist']} | {coins_txt}",
            "bar_open_ms": developing["bar_open_ms"],
            "bar_close_ist": developing["bar_close_ist"],
            "regime": developing["regime"],
            "aligned_cnt": developing["aligned_cnt"],
            "coins": [o["coin"] for o in developing["orders"][:5]],
        }

    active_slots = [
        {
            "coin": (p["sym"].replace("USDT", "")[4:] if p["sym"].startswith("1000") else p["sym"].replace("USDT", "")),
            "side": "LONG" if p["side"] == 1 else "SHORT",
            "entry_ist": fmt_ist(p["entry_t"] + 3_600_000),
            "hours_left": max(0, 48 - int((now_ms - p["entry_t"]) // 3_600_000)),
        }
        for p in open_now
    ]

    return {
        "ok": True,
        "host": "AWS Tokyo EC2 (24/7 Cloud)",
        "ts_ms": now_ms,
        "updated_ist": fmt_ist(now_ms),
        "secs_to_close": secs_to_close,
        "coins_scanned": len(raw_map),
        "active_slots": active_slots,
        "expired_48h": expired_48h,
        "slots_full": (
            sum(1 for p in open_now if p["side"] == 1) >= 5
            or sum(1 for p in open_now if p["side"] == -1) >= 5
        ),
        "closed": closed,
        "developing": developing,
        "alert_event": alert_event,
    }


def publish_s3(payload: dict):
    tmp = LOCAL_OUT + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
    os.replace(tmp, LOCAL_OUT)
    subprocess.run(
        [
            "aws", "s3", "cp", LOCAL_OUT, f"s3://{BUCKET}/{S3_KEY}",
            "--region", REGION,
            "--content-type", "application/json",
            "--cache-control", "no-store, no-cache, must-revalidate, max-age=0",
            "--quiet",
        ],
        timeout=15,
        check=True,
    )


def main():
    print("=== 24/7 Cloud Dual-EMA 42-Coin Breakout Scanner STARTED ===", flush=True)
    last_log = 0
    while True:
        t0 = time.time()
        try:
            res = scan_once(15.0)
            if res.get("ok"):
                publish_s3(res)
                if t0 - last_log >= 60 or res.get("alert_event"):
                    cl = res["closed"]
                    dv = res["developing"]
                    print(
                        f"[{res['updated_ist']}] BTC={dv['btc_px']} reg={dv['regime']} "
                        f"closed={cl['aligned_cnt']} dev={dv['aligned_cnt']} alert={bool(res.get('alert_event'))}",
                        flush=True,
                    )
                    last_log = t0
        except Exception as e:
            print(f"[ERR] {e}", flush=True)

        # Sleep precisely so we NEVER miss :28:45 or :30:06 IST
        now_s = time.time()
        sec_in_hr = now_s % 3600
        if 3510 <= sec_in_hr or sec_in_hr <= 35:
            sleep_s = 6.0
        else:
            sleep_s = max(5.0, 15.0 - (time.time() - t0))
        time.sleep(sleep_s)


if __name__ == "__main__":
    main()
