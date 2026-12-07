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
    lim = 400 if sym == "BTCUSDT" else 50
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


def ema_last(vals, period: int) -> float:
    k = 2.0 / (period + 1.0)
    e = vals[0]
    for v in vals[1:]:
        e = v * k + e * (1.0 - k)
    return e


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
    sl_pct = max(0.018, min(0.08, 3.0 * ap))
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

    def build_view(offset: int) -> dict:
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
        orders = [format_order(r, live_map.get(r["sym"], r["cl"]), risk_usd) for r in aligned[:5]]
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
            "signal_active": (need_side != 0 and len(aligned) >= 3),
            "orders": orders,
            "watchlist": watchlist,
        }

    now_sec = int(time.time())
    now_ms = now_sec * 1000
    sec_into_hr = now_sec % 3600
    secs_to_close = 3600 - sec_into_hr
    closed = build_view(-2)
    developing = build_view(-1)

    # Alert event logic for Android APK push notifications (deduplicated by unique id)
    alert_event = None
    if closed["signal_active"]:
        coins_txt = ", ".join(o["coin"] for o in closed["orders"][:5])
        side_lbl = "SHORT" if closed["regime"] == "SHORT_ONLY" else "LONG"
        alert_event = {
            "id": f"closed_{closed['bar_open_ms']}",
            "kind": "confirmed_close",
            "title": f"EXECUTE NOW: {closed['aligned_cnt']}/42 {side_lbl}",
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
            "title": f"1-MIN WARNING: {developing['aligned_cnt']}/42 {side_lbl}",
            "body": f"Closes at {developing['bar_close_ist']} | {coins_txt}",
            "bar_open_ms": developing["bar_open_ms"],
            "bar_close_ist": developing["bar_close_ist"],
            "regime": developing["regime"],
            "aligned_cnt": developing["aligned_cnt"],
            "coins": [o["coin"] for o in developing["orders"][:5]],
        }

    return {
        "ok": True,
        "host": "AWS Tokyo EC2 (24/7 Cloud)",
        "ts_ms": now_ms,
        "updated_ist": fmt_ist(now_ms),
        "secs_to_close": secs_to_close,
        "coins_scanned": len(raw_map),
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
