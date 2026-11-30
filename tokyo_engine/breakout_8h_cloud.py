#!/usr/bin/env python3
"""24/7 Cloud Paper Auto-Trader for Breakout $33 Pro (BTC, ETH, BNB, UNI, AAVE | 8h 20-bar Breakout + Vol + Footprint)."""
import json
import os
import time
import urllib.request
from datetime import datetime, timedelta, timezone

STATE_PATH = "/opt/crypto-arb-bot/breakout_8h_state.json"
COINS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "UNIUSDT", "AAVEUSDT"]

FEE_PRO = 33.0
SIZE = 5000.0
TARGET = 600.0
STATIC_DD = 250.0
DAILY_LIM = 150.0
SPLIT = 0.80
RT_COST = 0.0010
SWAP_DAY = 0.00033
SL_PCT = 0.030
EVAL_RR = 3.5
FUND_RR = 1.5
VR_MIN = 1.1
DP_MIN = 0.05
IST = timezone(timedelta(hours=5, minutes=30))


def fmt_ts(ts_sec):
    dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
    dt_ist = dt_utc.astimezone(IST)
    return {
        "ts": int(ts_sec),
        "ist": dt_ist.strftime("%d %b %H:%M IST"),
        "utc": dt_utc.strftime("%Y-%m-%d %H:%M UTC"),
    }


def http_json(url, timeout=8):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def day_id(ts):
    return int((ts - 1800) // 86400)


def init_slot(sym):
    return {
        "symbol": sym,
        "coin": sym.replace("USDT", ""),
        "stage": "EVAL",
        "ticket_no": 1,
        "bal": SIZE,
        "day_id": day_id(time.time()),
        "day_start": SIZE,
        "cooldown_until": 0,
        "last_bar_acted": 0,
        "pos": None,
        "passes": 0,
        "fails": 0,
        "wins": 0,
        "losses": 0,
        "realized_pnl": 0.0,
        "payouts": 0,
        "withdrawn": 0.0,
    }


def load_state():
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                st = json.load(f)
            # Auto-initialize any newly added coin slots while preserving existing history
            slots = st.setdefault("slots", {})
            for s in COINS:
                if s not in slots:
                    slots[s] = init_slot(s)
                    st["wallet_cash"] = round(float(st.get("wallet_cash", 0.0)) - FEE_PRO, 2)
                    st["total_tickets"] = int(st.get("total_tickets", 0)) + 1
                    st.setdefault("events", []).insert(0, {
                        "ts": fmt_ts(time.time())["ist"],
                        "msg": f"Added {s} as staggered $33 Pro slot (-$33).",
                    })
            return st
        except Exception:
            pass
    now = time.time()
    return {
        "host": "AWS Tokyo EC2 (24/7 Cloud)",
        "started": fmt_ts(now),
        "last_tick": fmt_ts(now),
        "start_wallet": 500.0,
        "wallet_cash": 500.0 - len(COINS) * FEE_PRO,
        "total_tickets": len(COINS),
        "total_passes": 0,
        "total_withdrawn": 0.0,
        "market": {},
        "slots": {s: init_slot(s) for s in COINS},
        "closed_trades": [],
        "events": [
            {
                "ts": fmt_ts(now)["ist"],
                "msg": f"Started 24/7 Cloud Auto-Trader on AWS Tokyo EC2: {len(COINS)} staggered $33 Pro slots ({', '.join(c.replace('USDT','') for c in COINS)}) from $500 wallet (-${int(len(COINS)*FEE_PRO)}).",
            }
        ],
    }


def add_event(st, msg):
    ts_str = fmt_ts(time.time())["ist"]
    print(f"[{ts_str}] {msg}", flush=True)
    st["events"].insert(0, {"ts": ts_str, "msg": msg})
    st["events"] = st["events"][:60]


def save_state(st):
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, separators=(",", ":"))
    os.replace(tmp, STATE_PATH)


def poll_once(st):
    now = time.time()
    opened_bar_ts = set()
    for s in COINS:
        sl = st["slots"][s]
        if sl["pos"]:
            opened_bar_ts.add(sl["last_bar_acted"])

    for sym in COINS:
        k = http_json(f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=8h&limit=25")
        bars = []
        for x in k:
            tot = float(x[7])
            buy = float(x[10])
            delta = 2.0 * buy - tot
            bars.append(
                {
                    "t": int(x[0]),
                    "o": float(x[1]),
                    "h": float(x[2]),
                    "l": float(x[3]),
                    "c": float(x[4]),
                    "v": tot,
                    "dp": (delta / tot) if tot > 0 else 0.0,
                }
            )
        prev20 = bars[-22:-2]
        hi20 = max(b["h"] for b in prev20)
        lo20 = min(b["l"] for b in prev20)
        avgv = sum(b["v"] for b in prev20) / len(prev20)
        lc = bars[-2]
        prev_c = bars[-3]["c"]
        live = bars[-1]["c"]
        vr = lc["v"] / avgv if avgv > 0 else 0.0
        dp = lc["dp"]

        sig = 0
        if lc["c"] > hi20 and prev_c <= hi20 and vr >= VR_MIN and dp >= DP_MIN:
            sig = 1
        elif lc["c"] < lo20 and prev_c >= lo20 and vr >= VR_MIN and dp <= -DP_MIN:
            sig = -1

        st["market"][sym] = {
            "coin": sym.replace("USDT", ""),
            "live": live,
            "hi20": hi20,
            "lo20": lo20,
            "last_close": lc["c"],
            "last_bar_t": lc["t"],
            "vr": round(vr, 2),
            "dp_pct": round(dp * 100.0, 2),
            "signal": "LONG" if sig == 1 else ("SHORT" if sig == -1 else "WATCHING"),
        }

        sl = st["slots"][sym]
        did = day_id(now)
        if did != sl["day_id"]:
            sl["day_id"] = did
            sl["day_start"] = sl["bal"]

        static_floor = SIZE - STATIC_DD
        daily_floor = sl["day_start"] - DAILY_LIM
        hard_floor = max(static_floor, daily_floor)

        pos = sl["pos"]
        if pos is not None:
            gret = (live - pos["entry"]) / pos["entry"] if pos["dir"] == 1 else (pos["entry"] - live) / pos["entry"]
            days = max(0.0, (now - pos["open_ts"]) / 86400.0)
            fee_usd = pos["notional"] * (RT_COST + SWAP_DAY * days)
            upnl = pos["notional"] * gret - fee_usd
            pos["upnl"] = round(upnl, 2)
            pos["fees_est"] = round(fee_usd, 2)
            eq = sl["bal"] + upnl

            hit_sl = (live <= pos["sl"]) if pos["dir"] == 1 else (live >= pos["sl"])
            hit_tp = (live >= pos["tp"]) if pos["dir"] == 1 else (live <= pos["tp"])
            breached = eq <= hard_floor

            if breached or hit_sl or hit_tp:
                reason = "BREACH" if breached else ("SL LOSS" if hit_sl else "TP WIN")
                exit_px = live if breached else (pos["sl"] if hit_sl else pos["tp"])
                gret_f = (
                    (exit_px - pos["entry"]) / pos["entry"]
                    if pos["dir"] == 1
                    else (pos["entry"] - exit_px) / pos["entry"]
                )
                net_pnl = round(pos["notional"] * gret_f - fee_usd, 2)
                sl["bal"] = round(sl["bal"] + net_pnl, 2)
                sl["realized_pnl"] = round(sl["realized_pnl"] + net_pnl, 2)
                if net_pnl >= 0:
                    sl["wins"] += 1
                else:
                    sl["losses"] += 1

                ct = fmt_ts(now)
                closed_rec = {
                    "id": len(st["closed_trades"]) + 1,
                    "coin": sl["coin"],
                    "ticket_no": sl["ticket_no"],
                    "stage": sl["stage"],
                    "side": pos["side"],
                    "qty": pos["qty"],
                    "notional": pos["notional"],
                    "entry": pos["entry"],
                    "exit": exit_px,
                    "sl": pos["sl"],
                    "tp": pos["tp"],
                    "open_ist": pos["open_ist"],
                    "open_utc": pos["open_utc"],
                    "close_ist": ct["ist"],
                    "close_utc": ct["utc"],
                    "fees": round(fee_usd, 2),
                    "pnl": net_pnl,
                    "reason": reason,
                }
                st["closed_trades"].insert(0, closed_rec)
                st["closed_trades"] = st["closed_trades"][:150]
                sl["pos"] = None
                add_event(
                    st,
                    f"[{sl['coin']}] CLOSED {pos['side']} ({reason}) | Open {pos['open_ist']} @ {pos['entry']} -> Close {ct['ist']} @ {exit_px} | Net ${net_pnl:+.2f}",
                )

                if breached or sl["bal"] <= static_floor + 5.0 or sl["bal"] <= daily_floor + 5.0:
                    if sl["stage"] == "EVAL":
                        sl["fails"] += 1
                    if st["wallet_cash"] >= FEE_PRO:
                        st["wallet_cash"] = round(st["wallet_cash"] - FEE_PRO, 2)
                        st["total_tickets"] += 1
                        sl["ticket_no"] += 1
                        sl["stage"] = "EVAL"
                        sl["bal"] = SIZE
                        sl["day_start"] = SIZE
                        add_event(st, f"[{sl['coin']}] Bought Ticket #{sl['ticket_no']} (-$33) | Wallet ${st['wallet_cash']:.2f}")
                    else:
                        sl["stage"] = "PAUSED_NO_CASH"
                elif sl["stage"] == "EVAL" and sl["bal"] >= SIZE + TARGET:
                    sl["passes"] += 1
                    st["total_passes"] += 1
                    sl["stage"] = "FUNDED"
                    sl["bal"] = SIZE
                    sl["day_start"] = SIZE
                    add_event(st, f"[{sl['coin']}] PASSED EVAL -> FUNDED $5,000!")
                elif sl["stage"] == "FUNDED" and (sl["bal"] - SIZE) >= 150.0:
                    gross = sl["bal"] - SIZE
                    pay = round(gross * SPLIT, 2)
                    st["wallet_cash"] = round(st["wallet_cash"] + pay, 2)
                    st["total_withdrawn"] = round(st["total_withdrawn"] + pay, 2)
                    sl["withdrawn"] = round(sl["withdrawn"] + pay, 2)
                    sl["payouts"] += 1
                    sl["bal"] = SIZE
                    sl["day_start"] = SIZE
                    sl["cooldown_until"] = (day_id(now) + 1) * 86400 + 1800
                    add_event(st, f"[{sl['coin']}] PAYOUT +${pay:.2f} USDC | Wallet ${st['wallet_cash']:.2f}")
            continue

        if (
            sl["stage"] in ("EVAL", "FUNDED")
            and now >= sl["cooldown_until"]
            and sig != 0
            and lc["t"] != sl["last_bar_acted"]
            and lc["t"] not in opened_bar_ts
        ):
            avail = min(130.0, sl["bal"] - hard_floor - 15.0)
            if avail < 30.0:
                continue
            notional = avail / (SL_PCT + RT_COST)
            if sl["stage"] == "EVAL":
                rem = (SIZE + TARGET - sl["bal"]) + 15.0
                tp_pct = min(SL_PCT * EVAL_RR, max(SL_PCT, (rem / notional) + RT_COST))
            else:
                tp_pct = SL_PCT * FUND_RR
            sl_p = live * (1.0 - SL_PCT) if sig == 1 else live * (1.0 + SL_PCT)
            tp_p = live * (1.0 + tp_pct) if sig == 1 else live * (1.0 - tp_pct)
            qty = notional / live
            ot = fmt_ts(now)
            sl["pos"] = {
                "side": "LONG" if sig == 1 else "SHORT",
                "dir": sig,
                "entry": live,
                "open_ts": now,
                "open_ist": ot["ist"],
                "open_utc": ot["utc"],
                "qty": round(qty, 4),
                "notional": round(notional, 2),
                "sl": round(sl_p, 4),
                "tp": round(tp_p, 4),
                "upnl": 0.0,
                "fees_est": 0.0,
            }
            sl["last_bar_acted"] = lc["t"]
            opened_bar_ts.add(lc["t"])
            add_event(
                st,
                f"[{sl['coin']}] AUTO-OPEN {sl['pos']['side']} {qty:.4f} {sl['coin']} @ {live} ({ot['ist']}) | SL {sl_p:.4g} | TP {tp_p:.4g}",
            )

    st["last_tick"] = fmt_ts(now)
    save_state(st)


def main():
    st = load_state()
    print("=== 24/7 Cloud 4-Coin 8h Breakout Auto-Trader STARTED ===", flush=True)
    while True:
        try:
            poll_once(st)
        except Exception as e:
            print(f"[ERR] {e}", flush=True)
        time.sleep(20)


if __name__ == "__main__":
    main()
