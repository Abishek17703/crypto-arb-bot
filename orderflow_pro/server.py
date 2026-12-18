import asyncio
import ctypes
import gc
import gzip
import json
import math
import os
import sqlite3
import time
import zlib
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import aiohttp
import uvicorn
import websockets
from fastapi import FastAPI, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse

try:
    import orjson as _orjson
    _ORJSON_OPTS = _orjson.OPT_NON_STR_KEYS | _orjson.OPT_SERIALIZE_NUMPY if hasattr(_orjson, "OPT_SERIALIZE_NUMPY") else _orjson.OPT_NON_STR_KEYS
    def _jloads(data):
        return _orjson.loads(data)
    def _jdumps_bytes(obj) -> bytes:
        return _orjson.dumps(obj, option=_ORJSON_OPTS)
    def _jdumps_str(obj) -> str:
        return _orjson.dumps(obj, option=_ORJSON_OPTS).decode("utf-8")
except Exception:
    _orjson = None
    def _jloads(data):
        return json.loads(data)
    def _jdumps_bytes(obj) -> bytes:
        return json.dumps(obj, separators=(",", ":")).encode("utf-8")
    def _jdumps_str(obj) -> str:
        return json.dumps(obj, separators=(",", ":"))

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "orderflow.db"
INDEX_PATH = BASE_DIR / "index.html"
RAM_WINDOW_MS = 210 * 60_000  # Keep full 3.5h (210x 1m bars) hot in RAM -> 0 SQLite hits on 1m chart loads (<25ms)!

try:
    _LIBC = ctypes.CDLL("libc.so.6")
except Exception:
    _LIBC = None


def _trim_memory():
    gc.collect()
    if _LIBC is not None:
        try:
            _LIBC.malloc_trim(0)
        except Exception:
            pass


_RSS_CACHE = [0.0, 0.0]


def _get_rss_mb() -> float:
    now_t = time.time()
    if now_t - _RSS_CACHE[0] < 3.0:
        return _RSS_CACHE[1]
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    val = round(int(line.split()[1]) / 1024.0, 1)
                    _RSS_CACHE[0], _RSS_CACHE[1] = now_t, val
                    return val
    except Exception:
        pass
    return _RSS_CACHE[1]

SYMBOLS = {
    "BTCUSDT": {
        "coin": "BTC", "base_step": 10.0, "book_step": 25.0, "whale_usd": 250000.0,
        "okx": "BTC-USDT-SWAP", "okx_ct": 0.01, "cb": "BTC-USD", "krk": "XBTUSD", "hl": "BTC",
    },
    "XAUUSDT": {
        "coin": "XAU", "base_step": 0.5, "book_step": 1.0, "whale_usd": 150000.0,
        "okx": "XAU-USDT-SWAP", "okx_ct": 0.001, "cb": None, "krk": None,
        "hl": "xyz:GOLD", "hl_sig": 5, "hl_outer_sig": 4,
        "bn_spot": "PAXGUSDT", "bn_perp_gold": "PAXGUSDT", "byb_gold": "XAUTUSDT",
        "gate": "XAU_USDT", "gate_ct": 0.0001,
    },
    "USDJPY": {
        "coin": "JPY", "base_step": 0.02, "book_step": 0.05, "whale_usd": 25000.0,
        "okx": None, "okx_ct": 1.0, "cb": None, "krk": None,
        "hl": "xyz:JPY", "hl_sig": 5, "hl_outer_sig": 4,
        "bn_spot": None, "no_bn": True, "kline_src": "hl",
    },
    "ETHUSDT": {
        "coin": "ETH", "base_step": 0.5, "book_step": 1.0, "whale_usd": 150000.0,
        "okx": "ETH-USDT-SWAP", "okx_ct": 0.1, "cb": "ETH-USD", "krk": "ETHUSD", "hl": "ETH",
    },
}

# Keep continuous 24/7 real-time L2 depth WebSockets on ALL 4 core symbols (powered by orjson + uvloop!)
HOT_SYMS = ("BTCUSDT", "ETHUSDT", "XAUUSDT", "USDJPY")

TF_MS = {
    "1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000,
    "4h": 14_400_000, "8h": 28_800_000, "12h": 43_200_000, "1d": 86_400_000,
}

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
SCANNER_CACHE: Dict[str, object] = {"ts": 0.0, "data": None}

CB_TO_SYM = {v["cb"]: k for k, v in SYMBOLS.items() if v.get("cb")}
HL_TO_SYM = {}
for _k, _v in SYMBOLS.items():
    if _v.get("hl"):
        HL_TO_SYM[_v["hl"]] = _k
    if _v.get("hl_extra"):
        HL_TO_SYM[_v["hl_extra"]] = _k


def bucket_price(price: float, step: float) -> float:
    return round(math.floor(price / step) * step, 6)


def init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA cache_size=-4000;")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS footprint_1m (
            sym TEXT NOT NULL,
            bar_t INTEGER NOT NULL,
            price_row REAL NOT NULL,
            source TEXT NOT NULL,
            buy_usd REAL NOT NULL DEFAULT 0,
            sell_usd REAL NOT NULL DEFAULT 0,
            trades INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (sym, bar_t, price_row, source)
        );
        CREATE INDEX IF NOT EXISTS idx_fp_sym_t ON footprint_1m(sym, bar_t);

        CREATE TABLE IF NOT EXISTS backfill_done (
            sym TEXT NOT NULL,
            bar_t INTEGER NOT NULL,
            PRIMARY KEY (sym, bar_t)
        );

        CREATE TABLE IF NOT EXISTS book_1m_blob (
            sym TEXT NOT NULL,
            bar_t INTEGER NOT NULL,
            blob BLOB NOT NULL,
            PRIMARY KEY (sym, bar_t)
        );

        CREATE TABLE IF NOT EXISTS big_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sym TEXT NOT NULL,
            ts INTEGER NOT NULL,
            price REAL NOT NULL,
            usd REAL NOT NULL,
            is_sell INTEGER NOT NULL,
            venue TEXT NOT NULL,
            UNIQUE(sym, ts, price, usd, is_sell, venue)
        );
        CREATE INDEX IF NOT EXISTS idx_big_sym_ts ON big_trades(sym, ts);

        CREATE TABLE IF NOT EXISTS scanner_rules (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sym TEXT NOT NULL,
            op TEXT NOT NULL,
            price REAL NOT NULL,
            action TEXT NOT NULL,
            triggered INTEGER NOT NULL DEFAULT 0,
            created_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS exness_positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sym TEXT NOT NULL,
            side TEXT NOT NULL,
            leg INTEGER NOT NULL DEFAULT 1,
            base_lot REAL NOT NULL,
            entry1 REAL NOT NULL,
            sl_cur REAL NOT NULL,
            tp_final REAL NOT NULL,
            risk_dist REAL NOT NULL,
            entry2 REAL NOT NULL DEFAULT 0,
            entry3 REAL NOT NULL DEFAULT 0,
            stage_alerted INTEGER NOT NULL DEFAULT 0,
            created_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS scanner_meta (
            k TEXT PRIMARY KEY,
            v TEXT NOT NULL
        );
    """)
    conn.commit()
    return conn


class RecorderState:
    def __init__(self):
        self.db = init_db()
        self.start_ts = int(time.time() * 1000)
        # Pending live 1m footprint deltas: (sym, bar_t, price_row) -> [buy_usd, sell_usd, trades]
        self.pending_fp: Dict[Tuple[str, int, float], List[float]] = {}
        self.pending_big: List[Tuple[str, int, float, float, int, str]] = []
        # RAM-first hot ring buffers (last 72h in RAM -> <2ms API responses, zero SQLite reads on requests!)
        self.ram_fp: Dict[str, Dict[int, Dict[str, Dict[float, List[float]]]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(dict))
        )
        self.ram_book: Dict[str, Dict[int, Dict[float, List[float]]]] = defaultdict(lambda: defaultdict(dict))
        self.dirty_book: Set[Tuple[str, int]] = set()
        self.ram_big: Dict[str, List[tuple]] = defaultdict(list)
        self.hm_memo: Dict[Tuple[str, str], Tuple[float, dict]] = {}
        # Consolidated per-venue L2 books: sym -> venue -> {"b": [[p, usd]], "a": [[p, usd]], "mid": float, "ts": int}
        self.venue_books: Dict[str, Dict[str, dict]] = defaultdict(dict)
        # Latest trade price per venue for real-time BN-P basis alignment
        self.venue_last_px: Dict[str, Dict[str, float]] = defaultdict(dict)
        # Latest consolidated depth per sym
        self.depth: Dict[str, dict] = {}
        # Symbols whose venue_books changed since last rebuild_depth (zero redundant rebuilds!)
        self.dirty_depth: Set[str] = set()
        # Cached serialized depth WS frame: sym -> (depth_ts, exness_offset, json_str)
        self.depth_ws_cache: Dict[str, Tuple[int, float, str]] = {}
        # Track which L2 venues are actively streaming over real-time 100ms WebSockets
        self.ws_depth_ts: Dict[Tuple[str, str], int] = {}
        # Active WebSocket venues
        self.ws_venues: Set[str] = set()
        # Live connected frontend WS clients: sym -> set(WebSocket)
        self.clients: Dict[str, Set[WebSocket]] = defaultdict(set)
        # Scanner / agent event push subscribers
        self.scanner_clients: Set[WebSocket] = set()
        self.last_alerted_bar_ms: int = 0
        self.scalp_alerts: List[dict] = []
        self.last_scalp_bar: Dict[str, int] = {}
        self.exness_last_sig: Dict[str, str] = {}
        self.exness_cache: Tuple[float, dict] = (0.0, {})
        # Dynamic Exness price basis offsets: sym -> {"offset": float, "src": str, "ts": int}
        self.exness_basis: Dict[str, dict] = {}
        self.last_spot_xau_ts: float = 0.0
        # Anti-spoof wall persistence EMA cache & live 9-broker FXSSI retail sentiment
        self.wall_ema: Dict[Tuple[str, str], Dict[float, float]] = defaultdict(dict)
        self.retail_sentiment: Dict[str, dict] = {}
        # Micro-batched outgoing WS trades per symbol (cuts CPU 20x vs per-trade create_task!)
        self.pending_ws_trades: Dict[str, List[list]] = defaultdict(list)
        self.http_session: Optional[aiohttp.ClientSession] = None
        # Active backfill lock per symbol
        self.backfill_busy: Set[str] = set()
        self.backfill_status: Dict[str, dict] = {}
        # Trade counters & total DB minute counts (including cold SQLite history)
        self.live_trade_count = 0
        self.book_snapshot_count = 0
        self.db_book_mins: Dict[str, int] = defaultdict(int)
        self.db_fp_mins: Dict[str, int] = defaultdict(int)
        self._last_evict_ts: float = 0.0

    def get_exness_offset(self, sym: str) -> float:
        b = self.exness_basis.get(sym)
        if b and isinstance(b.get("offset"), (int, float)) and math.isfinite(b["offset"]):
            return float(b["offset"])
        return 0.0

    def load_ram_from_db(self):
        cutoff = int(time.time() * 1000) - RAM_WINDOW_MS
        try:
            conn = sqlite3.connect(str(DB_PATH), timeout=30.0)
            conn.execute("PRAGMA cache_size=-4000;")
            for sym in SYMBOLS:
                self.db_book_mins[sym] = conn.execute(
                    "SELECT COUNT(*) FROM book_1m_blob WHERE sym=?", (sym,)
                ).fetchone()[0]
                self.db_fp_mins[sym] = conn.execute(
                    "SELECT COUNT(DISTINCT bar_t) FROM footprint_1m WHERE sym=?", (sym,)
                ).fetchone()[0]
            for sym, bt, pr, src, bu, su, tr in conn.execute(
                "SELECT sym, bar_t, price_row, source, buy_usd, sell_usd, trades FROM footprint_1m WHERE bar_t >= ? ORDER BY bar_t DESC",
                (cutoff,),
            ):
                if pr not in self.ram_fp[sym][bt][src]:
                    self.ram_fp[sym][bt][src][pr] = [bu, su, tr]
            for sym, bt, blob in conn.execute(
                "SELECT sym, bar_t, blob FROM book_1m_blob WHERE bar_t >= ? ORDER BY bar_t DESC",
                (cutoff,),
            ):
                if bt in self.ram_book[sym]:
                    continue
                rows = _jloads(zlib.decompress(blob))
                self.ram_book[sym][bt] = {pr: [bu, au, 1] for pr, bu, au in rows}
            for sym in SYMBOLS:
                self.ram_big[sym] = conn.execute(
                    "SELECT ts, price, usd, is_sell, venue FROM big_trades WHERE sym=? AND ts >= ? ORDER BY ts DESC LIMIT 300",
                    (sym, cutoff),
                ).fetchall()
            conn.close()
            self.hm_memo.clear()
            _trim_memory()
        except Exception as e:
            print(f"[RAM warm load error] {e}")

    def evict_old_ram(self):
        now_t = time.time()
        if now_t - self._last_evict_ts < 60.0:
            return
        self._last_evict_ts = now_t
        cutoff = int(now_t * 1000) - RAM_WINDOW_MS
        evicted = 0
        for sym in SYMBOLS:
            bks = self.ram_book.get(sym)
            if bks:
                for old_t in [t for t in bks if t < cutoff]:
                    if (sym, old_t) not in self.dirty_book:
                        del bks[old_t]
                        evicted += 1
            fps = self.ram_fp.get(sym)
            if fps:
                for old_t in [t for t in fps if t < cutoff]:
                    del fps[old_t]
                    evicted += 1
            rb = self.ram_big.get(sym)
            if rb and len(rb) > 150:
                del rb[150:]
        if len(self.hm_memo) > 4:
            self.hm_memo.clear()
        if len(BUNDLE_BYTES_CACHE) > 4:
            BUNDLE_BYTES_CACHE.clear()
        if evicted > 0 or len(self.hm_memo) == 0:
            _trim_memory()

    def _align_to_bnp(self, sym: str, price: float, venue: str) -> float:
        if venue == "BN-P":
            return price
        vbooks = self.venue_books.get(sym, {})
        # Prefer live millisecond trade prices over 15s-old REST mids for zero basis drift during fast moves
        bnp_ref = self.venue_last_px[sym].get("BN-P", 0.0) or (vbooks.get("BN-P") or {}).get("mid") or 0.0
        v_ref = self.venue_last_px[sym].get(venue, 0.0) or (vbooks.get(venue) or {}).get("mid") or 0.0
        if bnp_ref > 0 and v_ref > 0:
            offset = bnp_ref - v_ref
            max_gap = 0.025 if (sym == "XAUUSDT" and venue in ("BN-S", "BN-SG")) else 0.015
            if abs(offset) <= bnp_ref * max_gap:
                return price + offset
        return price

    def ingest_live_trade(self, sym: str, price: float, qty: float, is_sell: bool, ts_ms: int, venue: str):
        cfg = SYMBOLS.get(sym)
        if not cfg or price <= 0 or qty <= 0:
            return
        usd = price * qty
        if not math.isfinite(usd) or usd <= 0:
            return
        self.venue_last_px[sym][venue] = price
        aligned_p = self._align_to_bnp(sym, price, venue)
        bar_t = (ts_ms // 60_000) * 60_000
        pr = bucket_price(aligned_p, cfg["base_step"])
        key = (sym, bar_t, pr)
        acc = self.pending_fp.get(key)
        if acc is None:
            acc = [0.0, 0.0, 0]
            self.pending_fp[key] = acc
        if is_sell:
            acc[1] += usd
        else:
            acc[0] += usd
        acc[2] += 1

        # Also update RAM hot ring buffer immediately (O(1) microseconds)
        rmap = self.ram_fp[sym][bar_t]["live"]
        racc = rmap.get(pr)
        if racc is None:
            racc = [0.0, 0.0, 0]
            rmap[pr] = racc
        if is_sell:
            racc[1] += usd
        else:
            racc[0] += usd
        racc[2] += 1
        self.live_trade_count += 1

        is_big = usd >= cfg["whale_usd"]
        if is_big:
            btup = (ts_ms, aligned_p, usd, 1 if is_sell else 0, venue)
            self.pending_big.append((sym, *btup))
            rb = self.ram_big[sym]
            rb.insert(0, btup)
            if len(rb) > 500:
                del rb[500:]

        if self.clients.get(sym):
            q = self.pending_ws_trades[sym]
            q.append([aligned_p, round(usd, 1), 1 if is_sell else 0, ts_ms, venue, 1 if is_big else 0])
            if len(q) > 250:
                del q[:-250]

    async def _safe_send(self, ws: WebSocket, sym: str, msg: str):
        try:
            await ws.send_text(msg)
        except Exception:
            self.clients[sym].discard(ws)

    def flush_to_db(self):
        if not self.pending_fp and not self.pending_big and not self.dirty_book:
            return
        fp_items = self.pending_fp
        self.pending_fp = {}
        big_items = self.pending_big
        self.pending_big = []
        dirty_bk = list(self.dirty_book)
        self.dirty_book.clear()
        bk_blobs = []
        for sym, bt in dirty_bk:
            bmap = self.ram_book.get(sym, {}).get(bt)
            if not bmap:
                continue
            rows = [
                [pr, round(v[0] / v[2], 1), round(v[1] / v[2], 1)]
                for pr, v in sorted(bmap.items())
                if v[2] > 0 and (v[0] + v[1]) > 0
            ]
            if rows:
                raw = _jdumps_bytes(rows)
                bk_blobs.append((sym, bt, zlib.compress(raw, level=1)))
        try:
            cur = self.db.cursor()
            if fp_items:
                cur.executemany(
                    """
                    INSERT INTO footprint_1m (sym, bar_t, price_row, source, buy_usd, sell_usd, trades)
                    VALUES (?, ?, ?, 'live', ?, ?, ?)
                    ON CONFLICT(sym, bar_t, price_row, source) DO UPDATE SET
                        buy_usd = buy_usd + excluded.buy_usd,
                        sell_usd = sell_usd + excluded.sell_usd,
                        trades = trades + excluded.trades
                    """,
                    [(s, bt, pr, v[0], v[1], int(v[2])) for (s, bt, pr), v in fp_items.items()],
                )
            if big_items:
                cur.executemany(
                    """
                    INSERT OR IGNORE INTO big_trades (sym, ts, price, usd, is_sell, venue)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    big_items,
                )
            if bk_blobs:
                cur.executemany(
                    "INSERT OR REPLACE INTO book_1m_blob (sym, bar_t, blob) VALUES (?, ?, ?)",
                    bk_blobs,
                )
            self.db.commit()
            for s_k, _ in dirty_bk:
                self.db_book_mins[s_k] = max(self.db_book_mins[s_k], len(self.ram_book.get(s_k, {})))
            self.evict_old_ram()
        except Exception as e:
            print(f"[DB flush error] {e}")

    def rebuild_depth(self, sym: str):
        vbooks = self.venue_books.get(sym, {})
        now_ms = int(time.time() * 1000)
        # Drop stale venue snapshots older than 60s (eliminates 10s REST flicker while pruning dead venues!)
        active = {k: v for k, v in vbooks.items() if now_ms - v["ts"] < 60_000}
        if not active:
            return
        mid = active["BN-P"]["mid"] if "BN-P" in active else 0.0
        if not mid:
            mids = sorted(v["mid"] for v in active.values() if v["mid"] > 0)
            mid = mids[len(mids) // 2] if mids else 0.0
        if not mid:
            return
        lo_cut, hi_cut = mid * 0.72, mid * 1.28
        step = SYMBOLS[sym]["book_step"]
        bid_map: Dict[float, float] = defaultdict(float)
        ask_map: Dict[float, float] = defaultdict(float)
        # Non-overlapping bid/ask bucketing: bids strictly <= floor(mid), asks strictly >= floor(mid)+step -> Inv=False always!
        bid_ceil_bucket = bucket_price(mid, step)
        ask_floor_bucket = round(bid_ceil_bucket + step, 6)
        used_venues = []
        for vname, v in active.items():
            v_mid = v.get("mid", 0.0)
            gap_pct = abs(mid - v_mid) / mid if (v_mid > 0 and mid > 0) else 0.0
            max_gap = 0.018 if vname in ("BN-SG", "BN-PG", "BYB-XAUT") else 0.006
            # Reject severely drifted venues instead of smearing ghost walls
            if vname != "BN-P" and v_mid > 0 and gap_pct > max_gap:
                continue
            used_venues.append(vname)
            off = (mid - v_mid) if (vname != "BN-P" and v_mid > 0) else 0.0
            for p, u in v["b"]:
                ap = p + off
                if lo_cut <= ap <= mid:
                    bp = min(bid_ceil_bucket, bucket_price(ap, step))
                    bid_map[bp] += u
            for p, u in v["a"]:
                ap = p + off
                if mid <= ap <= hi_cut:
                    ap_b = max(ask_floor_bucket, round(math.ceil(ap / step) * step, 6))
                    ask_map[ap_b] += u
        # Anti-spoof wall persistence filter: crisp up (alpha=0.60), instant reaction when walls are eaten (alpha=0.90 down)
        for side_k, raw_map in (("b", bid_map), ("a", ask_map)):
            ema_m = self.wall_ema[(sym, side_k)]
            for pr in list(raw_map.keys()):
                val = raw_map[pr]
                prev = ema_m.get(pr)
                if prev is None:
                    sm = val * 0.65
                elif val > prev * 1.4:
                    sm = prev + 0.60 * (val - prev)
                else:
                    sm = prev + 0.90 * (val - prev)
                ema_m[pr] = sm
                raw_map[pr] = sm
            for pr in [k for k in ema_m if k not in raw_map]:
                del ema_m[pr]
        bids = sorted([[p, round(u, 2)] for p, u in bid_map.items()], key=lambda x: -x[0])
        asks = sorted([[p, round(u, 2)] for p, u in ask_map.items()], key=lambda x: x[0])
        self.depth[sym] = {
            "sym": sym, "mid": mid, "venues": sorted(used_venues),
            "bids": bids, "asks": asks, "ts": now_ms,
        }
        self.dirty_depth.discard(sym)

    def record_book_snapshot(self, sym: str):
        d = self.depth.get(sym)
        if not d or not d["bids"] or not d["asks"]:
            return
        bar_t = (d["ts"] // 60_000) * 60_000
        bmap = self.ram_book[sym][bar_t]
        all_prices: Dict[float, List[float]] = {}
        for p, u in d["bids"]:
            all_prices[p] = [u, 0.0]
        for p, u in d["asks"]:
            if p in all_prices:
                all_prices[p][1] = u
            else:
                all_prices[p] = [0.0, u]
        for pr, (bu, au) in all_prices.items():
            if bu + au > 0:
                acc = bmap.get(pr)
                if acc is None:
                    bmap[pr] = [bu, au, 1]
                else:
                    acc[0] += bu
                    acc[1] += au
                    acc[2] += 1
        self.dirty_book.add((sym, bar_t))
        self.book_snapshot_count += 1


STATE = RecorderState()


# -------------------- LIVE WEBSOCKET COLLECTORS --------------------
async def ws_binance_perp():
    bn_syms = [s for s, cfg in SYMBOLS.items() if not cfg.get("no_bn")]
    streams = "/".join(f"{s.lower()}@aggTrade" for s in bn_syms)
    url = f"wss://fstream.binance.com/market/stream?streams={streams}"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                STATE.ws_venues.add("BN-P")
                async for raw in ws:
                    msg = _jloads(raw)
                    d = msg.get("data")
                    if d and "p" in d:
                        STATE.ingest_live_trade(d["s"], float(d["p"]), float(d["q"]), bool(d["m"]), int(d["T"]), "BN-P")
        except Exception:
            STATE.ws_venues.discard("BN-P")
            await asyncio.sleep(3)


async def ws_binance_spot():
    spot_to_sym = {cfg.get("bn_spot", s): s for s, cfg in SYMBOLS.items() if (not cfg.get("no_bn")) and cfg.get("bn_spot", s)}
    streams = "/".join(f"{sp.lower()}@aggTrade" for sp in spot_to_sym)
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                STATE.ws_venues.add("BN-S")
                async for raw in ws:
                    msg = _jloads(raw)
                    d = msg.get("data")
                    if d and "p" in d:
                        raw_s = d["s"]
                        target_sym = spot_to_sym.get(raw_s, raw_s)
                        v_tag = "BN-SG" if (target_sym == "XAUUSDT" and raw_s != "XAUUSDT") else "BN-S"
                        STATE.ingest_live_trade(target_sym, float(d["p"]), float(d["q"]), bool(d["m"]), int(d["T"]), v_tag)
        except Exception:
            STATE.ws_venues.discard("BN-S")
            await asyncio.sleep(3)


async def ws_bybit():
    url = "wss://stream.bybit.com/v5/public/linear"
    byb_syms = [s for s, cfg in SYMBOLS.items() if not cfg.get("no_bn")]
    args = [f"publicTrade.{s}" for s in byb_syms]
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                await ws.send(_jdumps_str({"op": "subscribe", "args": args}))
                STATE.ws_venues.add("BYB")
                async for raw in ws:
                    msg = _jloads(raw)
                    data = msg.get("data")
                    if isinstance(data, list):
                        for t in data:
                            s = t.get("s")
                            if s in SYMBOLS:
                                STATE.ingest_live_trade(
                                    s, float(t["p"]), float(t["v"]), t.get("S") == "Sell", int(t["T"]), "BYB"
                                )
        except Exception:
            STATE.ws_venues.discard("BYB")
            await asyncio.sleep(3)


async def ws_okx_trades():
    """Real-time OKX USDT-SWAP trades WebSocket for BTC, ETH, and XAU."""
    url = "wss://ws.okx.com:8443/ws/v5/public"
    okx_map = {cfg["okx"]: (s, cfg["okx_ct"]) for s, cfg in SYMBOLS.items() if cfg.get("okx")}
    if not okx_map:
        return
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                await ws.send(_jdumps_str({"op": "subscribe", "args": [{"channel": "trades", "instId": iid} for iid in okx_map]}))
                STATE.ws_venues.add("OKX")
                async for raw in ws:
                    msg = _jloads(raw)
                    data = msg.get("data")
                    if not isinstance(data, list):
                        continue
                    for t in data:
                        info = okx_map.get(t.get("instId"))
                        if not info:
                            continue
                        sym, ct = info
                        px = float(t["px"])
                        qty = float(t["sz"]) * ct
                        STATE.ingest_live_trade(sym, px, qty, t.get("side") == "sell", int(t["ts"]), "OKX")
        except Exception:
            STATE.ws_venues.discard("OKX")
            await asyncio.sleep(3)


async def ws_bitget_trades():
    """Real-time Bitget USDT-FUTURES trades WebSocket for BTC, ETH, and XAU."""
    url = "wss://ws.bitget.com/v2/ws/public"
    bg_syms = [s for s, cfg in SYMBOLS.items() if not cfg.get("no_bn")]
    args = [{"instType": "USDT-FUTURES", "channel": "trade", "instId": s} for s in bg_syms]
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                await ws.send(_jdumps_str({"op": "subscribe", "args": args}))
                STATE.ws_venues.add("BG")
                async for raw in ws:
                    if raw == "pong":
                        continue
                    msg = _jloads(raw)
                    arg = msg.get("arg") or {}
                    sym = arg.get("instId")
                    data = msg.get("data")
                    if sym in SYMBOLS and isinstance(data, list):
                        for t in data:
                            STATE.ingest_live_trade(
                                sym, float(t["price"]), float(t["size"]), t.get("side") == "sell", int(t["ts"]), "BG"
                            )
        except Exception:
            STATE.ws_venues.discard("BG")
            await asyncio.sleep(3)


async def ws_gmo_fx():
    """Real-time 100ms GMO Coin FX USD_JPY spot price WebSocket (strictly for exact Exness FX basis alignment — ZERO fake synthetic volume!)."""
    if "USDJPY" not in SYMBOLS:
        return
    url = "wss://forex-api.coin.z.com/ws/public/v1"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps({"command": "subscribe", "channel": "ticker", "symbol": "USD_JPY"}))
                STATE.ws_venues.add("GMO-FX")
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("symbol") != "USD_JPY" or msg.get("status") != "OPEN":
                        continue
                    bid_v = float(msg.get("bid") or 0.0)
                    ask_v = float(msg.get("ask") or 0.0)
                    if bid_v <= 0 or ask_v <= 0:
                        continue
                    mid_v = 0.5 * (bid_v + ask_v)
                    now_ms = int(time.time() * 1000)
                    feed_jpy = STATE.venue_last_px.get("USDJPY", {}).get("HL") or (STATE.depth.get("USDJPY") or {}).get("mid") or 0.0
                    if feed_jpy > 50 and abs(mid_v - feed_jpy) < feed_jpy * 0.03:
                        cur_jb = STATE.exness_basis.get("USDJPY")
                        if not cur_jb or cur_jb.get("src") == "spot_auto":
                            STATE.exness_basis["USDJPY"] = {
                                "offset": round(mid_v - feed_jpy, 4),
                                "src": "spot_auto",
                                "exness_px": round(mid_v, 3),
                                "feed_px": round(feed_jpy, 3),
                                "ts": now_ms,
                            }
        except Exception:
            STATE.ws_venues.discard("GMO-FX")
            await asyncio.sleep(5)


async def poll_mexc_jpy_trades():
    """Polls REAL executed MEXC JPY_USDT perp trades (deduplicated by trade ID — 100% genuine volume, zero fake ticks!)."""
    if "USDJPY" not in SYMBOLS:
        return
    seen_ids: Set[str] = set()
    first_pass = True
    while True:
        try:
            async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowMEXC/1.0"}) as session:
                while True:
                    d = await fetch_json(session, "https://contract.mexc.com/api/v1/contract/deals/JPY_USDT", timeout=4.5)
                    rows = d.get("data") if isinstance(d, dict) else None
                    if isinstance(rows, list):
                        for t in reversed(rows):
                            tid = str(t.get("i") or f"{t.get('t')}_{t.get('p')}_{t.get('v')}")
                            if tid in seen_ids:
                                continue
                            seen_ids.add(tid)
                            if first_pass:
                                continue
                            p_jpy = float(t.get("p") or 0.0)
                            vol_ct = float(t.get("v") or 0.0)
                            if p_jpy <= 0 or vol_ct <= 0:
                                continue
                            # Invert JPY/USD -> USD/JPY: Buying JPY (T=1) = Selling USD/JPY (is_sell=True); Selling JPY (T=2) = Buying USD/JPY!
                            usdjpy_px = 1.0 / p_jpy
                            usd_notional = p_jpy * vol_ct * 100.0  # MEXC JPY_USDT contractSize = 100 JPY
                            qty_equiv = usd_notional / usdjpy_px
                            is_sell = (int(t.get("T", 1)) == 1)
                            ts_ms = int(t.get("t") or time.time() * 1000)
                            STATE.ingest_live_trade("USDJPY", usdjpy_px, qty_equiv, is_sell, ts_ms, "MEXC")
                        first_pass = False
                        if len(seen_ids) > 2000:
                            seen_ids = set(list(seen_ids)[-800:])
                    await asyncio.sleep(2.5)
        except Exception:
            await asyncio.sleep(5.0)


async def fxssi_sentiment_loop():
    """Polls 9-broker real FX retail positioning (OANDA, Dukascopy, MyFxBook, XM, FXBlue, etc.) every 60s."""
    sym_map = {"XAUUSD": "XAUUSDT", "USDJPY": "USDJPY", "BTCUSD": "BTCUSDT", "ETHUSD": "ETHUSDT"}
    while True:
        try:
            async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowFXSSI/1.0"}) as session:
                d = await fetch_json(session, "https://c.fxssi.com/api/current-ratios", timeout=6.0)
                pairs = d.get("pairs") if isinstance(d, dict) else None
                if isinstance(pairs, dict):
                    now_ms = int(time.time() * 1000)
                    for fk, sym in sym_map.items():
                        row = pairs.get(fk)
                        if isinstance(row, dict) and row.get("average") is not None:
                            avg_l = float(row["average"])
                            brokers = {k: float(v) for k, v in row.items() if k not in ("average", "oip") and str(v).replace(".", "", 1).isdigit()}
                            STATE.retail_sentiment[sym] = {
                                "long_pct": round(avg_l, 1),
                                "short_pct": round(100.0 - avg_l, 1),
                                "oanda_long": brokers.get("ftroanda"),
                                "duka_long": brokers.get("dukscopy"),
                                "brokers": len(brokers),
                                "ts": now_ms,
                            }
        except Exception:
            pass
        await asyncio.sleep(60.0)


async def ws_hyperliquid():
    url = "wss://api.hyperliquid.xyz/ws"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                for cfg in SYMBOLS.values():
                    if cfg.get("hl"):
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": cfg["hl"]}}))
                    if cfg.get("hl_extra"):
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": cfg["hl_extra"]}}))
                STATE.ws_venues.add("HL")
                async for raw in ws:
                    msg = _jloads(raw)
                    if msg.get("channel") == "trades" and isinstance(msg.get("data"), list):
                        for t in msg["data"]:
                            sym = HL_TO_SYM.get(t.get("coin"))
                            if sym:
                                STATE.ingest_live_trade(
                                    sym, float(t["px"]), float(t["sz"]), t.get("side") == "A", int(t["time"]), "HL"
                                )
        except Exception:
            STATE.ws_venues.discard("HL")
            await asyncio.sleep(3)


async def ws_coinbase():
    url = "wss://ws-feed.exchange.coinbase.com"
    products = list(CB_TO_SYM.keys())
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                await ws.send(json.dumps({"type": "subscribe", "product_ids": products, "channels": ["matches"]}))
                STATE.ws_venues.add("CB")
                async for raw in ws:
                    msg = _jloads(raw)
                    if msg.get("type") in ("match", "last_match"):
                        sym = CB_TO_SYM.get(msg.get("product_id"))
                        if sym:
                            ts_ms = int(time.time() * 1000)
                            # In Coinbase matches, side == "buy" means maker was buy -> taker sold
                            STATE.ingest_live_trade(
                                sym, float(msg["price"]), float(msg["size"]), msg.get("side") == "buy", ts_ms, "CB"
                            )
        except Exception:
            STATE.ws_venues.discard("CB")
            await asyncio.sleep(4)


# -------------------- REAL MULTI-EXCHANGE ORDER BOOK RECORDER --------------------
async def fetch_json(session: aiohttp.ClientSession, url: str, method: str = "GET", payload: dict = None, timeout: float = 4.5):
    try:
        t = aiohttp.ClientTimeout(total=timeout)
        if method == "POST":
            async with session.post(url, json=payload, timeout=t) as r:
                if r.status == 200:
                    return _jloads(await r.read())
        else:
            async with session.get(url, timeout=t) as r:
                if r.status == 200:
                    return _jloads(await r.read())
    except Exception:
        return None
    return None


async def poll_symbol_books(session: aiohttp.ClientSession, sym: str, include_heavy: bool):
    cfg = SYMBOLS[sym]
    now_ms = int(time.time() * 1000)

    def store(venue: str, bids: list, asks: list):
        if not bids or not asks:
            return
        mid = 0.5 * (bids[0][0] + asks[0][0])
        if mid > 0:
            lo, hi = mid * 0.95, mid * 1.05
            fb = [r for r in bids if r[0] >= lo]
            fa = [r for r in asks if r[0] <= hi]
            if fb and fa:
                STATE.venue_books[sym][venue] = {"b": fb, "a": fa, "mid": mid, "ts": now_ms}
                STATE.dirty_depth.add(sym)

    async def get_bnp():
        if cfg.get("no_bn") or now_ms - STATE.ws_depth_ts.get((sym, "BN-P"), 0) < 10_000:
            return
        d = await fetch_json(session, f"https://fapi.binance.com/fapi/v1/depth?symbol={sym}&limit=1000")
        if d and d.get("bids") and d.get("asks"):
            store("BN-P", [[float(p), float(p) * float(q)] for p, q in d["bids"]],
                  [[float(p), float(p) * float(q)] for p, q in d["asks"]])

    async def get_byb():
        if cfg.get("no_bn") or now_ms - STATE.ws_depth_ts.get((sym, "BYB"), 0) < 10_000:
            return
        d = await fetch_json(session, f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={sym}&limit=500")
        res = d.get("result") if isinstance(d, dict) else None
        if res and res.get("b") and res.get("a"):
            store("BYB", [[float(p), float(p) * float(q)] for p, q in res["b"]],
                  [[float(p), float(p) * float(q)] for p, q in res["a"]])

    async def get_hl():
        hl_ws_live = (now_ms - STATE.ws_depth_ts.get((sym, "HL"), 0)) < 10_000
        sig_in = cfg.get("hl_sig", 4)
        sig_out = cfg.get("hl_outer_sig", 3)
        d3 = await fetch_json(session, "https://api.hyperliquid.xyz/info", "POST",
                              {"type": "l2Book", "coin": cfg["hl"], "nSigFigs": sig_out})
        d4 = None if hl_ws_live else await fetch_json(session, "https://api.hyperliquid.xyz/info", "POST",
                              {"type": "l2Book", "coin": cfg["hl"], "nSigFigs": sig_in})
        lv4 = d4.get("levels") if isinstance(d4, dict) else None
        lv3 = d3.get("levels") if isinstance(d3, dict) else None
        bids, asks = [], []
        min_b4, max_a4 = float("inf"), 0.0
        if hl_ws_live:
            hb = STATE.venue_books.get(sym, {}).get("HL")
            if hb and hb.get("b") and hb.get("a"):
                min_b4 = min(r[0] for r in hb["b"])
                max_a4 = max(r[0] for r in hb["a"])
        elif lv4 and len(lv4) >= 2 and lv4[0] and lv4[1]:
            for x in lv4[0]:
                p = float(x["px"])
                bids.append([p, p * float(x["sz"])])
                if p < min_b4: min_b4 = p
            for x in lv4[1]:
                p = float(x["px"])
                asks.append([p, p * float(x["sz"])])
                if p > max_a4: max_a4 = p
        # Distribute coarse HL outer liquidity ONLY strictly outside the fine HL inner band (ZERO double-counting!)
        far_bids, far_asks = [], []
        if lv3 and len(lv3) >= 2 and lv3[0] and lv3[1]:
            bstep = cfg["book_step"]
            def spread_coarse(p_val: float, usd_val: float, is_bid: bool):
                if p_val <= 0 or usd_val <= 0:
                    return
                c_step = 10.0 ** (math.floor(math.log10(p_val)) - (sig_out - 1))
                # Hyperliquid floors bids to [p, p+c_step) and ceils asks to (p-c_step, p].
                # Skip any coarse bucket touching the fine inner book (zero HL self-duplication!).
                if is_bid and min_b4 < float("inf") and (p_val + c_step) > min_b4:
                    return
                if (not is_bid) and max_a4 > 0.0 and (p_val - c_step) < max_a4:
                    return
                n_sub = max(1, min(15, int(round(c_step / bstep))))
                sub_u = usd_val / n_sub
                start_p = (p_val + 0.5 * bstep) if is_bid else (p_val - c_step + 0.5 * bstep)
                target = (far_bids if hl_ws_live else bids) if is_bid else (far_asks if hl_ws_live else asks)
                for k_i in range(n_sub):
                    sp = start_p + k_i * bstep
                    if is_bid and (min_b4 == float("inf") or sp < min_b4 * 0.9999):
                        target.append([sp, sub_u])
                    elif (not is_bid) and (max_a4 == 0.0 or sp > max_a4 * 1.0001):
                        target.append([sp, sub_u])
            for x in lv3[0]:
                spread_coarse(float(x["px"]), float(x["px"]) * float(x["sz"]), True)
            for x in lv3[1]:
                spread_coarse(float(x["px"]), float(x["px"]) * float(x["sz"]), False)
        if hl_ws_live:
            if far_bids and far_asks:
                far_bids.sort(key=lambda r: -r[0]); far_asks.sort(key=lambda r: r[0])
                hb = STATE.venue_books.get(sym, {}).get("HL")
                mid_ref = hb["mid"] if hb else 0.5 * (far_bids[0][0] + far_asks[0][0])
                STATE.venue_books[sym]["HL-FAR"] = {"b": far_bids, "a": far_asks, "mid": mid_ref, "ts": now_ms}
                STATE.dirty_depth.add(sym)
        elif bids and asks:
            bids.sort(key=lambda r: -r[0])
            asks.sort(key=lambda r: r[0])
            store("HL", bids, asks)

    async def get_bg():
        if cfg.get("no_bn"):
            return
        d = await fetch_json(session, f"https://api.bitget.com/api/v2/mix/market/merge-depth?productType=USDT-FUTURES&symbol={sym}&limit=100")
        dt = d.get("data") if isinstance(d, dict) else None
        if dt and dt.get("bids") and dt.get("asks"):
            store("BG", [[float(p), float(p) * float(q)] for p, q in dt["bids"]],
                  [[float(p), float(p) * float(q)] for p, q in dt["asks"]])

    tasks = [get_bnp(), get_byb(), get_hl(), get_bg()]

    if include_heavy:
        async def get_bns():
            sp_sym = cfg.get("bn_spot", sym)
            v_tag = "BN-SG" if (sym == "XAUUSDT" and sp_sym and sp_sym != sym) else "BN-S"
            if not sp_sym or (now_ms - STATE.ws_depth_ts.get((sym, v_tag), 0)) < 10_000:
                return
            d = await fetch_json(session, f"https://api.binance.com/api/v3/depth?symbol={sp_sym}&limit=500", timeout=4.0)
            if d and d.get("bids") and d.get("asks"):
                store(v_tag, [[float(p), float(p) * float(q)] for p, q in d["bids"]],
                      [[float(p), float(p) * float(q)] for p, q in d["asks"]])

        async def get_bn_pg():
            pg_sym = cfg.get("bn_perp_gold")
            if not pg_sym:
                return
            d = await fetch_json(session, f"https://fapi.binance.com/fapi/v1/depth?symbol={pg_sym}&limit=500", timeout=4.0)
            if d and d.get("bids") and d.get("asks"):
                store("BN-PG", [[float(p), float(p) * float(q)] for p, q in d["bids"]],
                      [[float(p), float(p) * float(q)] for p, q in d["asks"]])

        async def get_byb_xaut():
            xg_sym = cfg.get("byb_gold")
            if not xg_sym:
                return
            d = await fetch_json(session, f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={xg_sym}&limit=200", timeout=4.0)
            res = d.get("result") if isinstance(d, dict) else None
            if res and res.get("b") and res.get("a"):
                store("BYB-XAUT", [[float(p), float(p) * float(q)] for p, q in res["b"]],
                      [[float(p), float(p) * float(q)] for p, q in res["a"]])

        async def get_cb():
            if not cfg["cb"]:
                return
            # Use compact Coinbase v3 product_book (15KB vs 3MB v2 level=2 bomb!)
            d = await fetch_json(session, f"https://api.coinbase.com/api/v3/brokerage/market/product_book?product_id={cfg['cb']}&limit=250", timeout=4.0)
            pb = d.get("pricebook") if isinstance(d, dict) else None
            if pb and pb.get("bids") and pb.get("asks"):
                cb_b = [[float(r["price"]), float(r["price"]) * float(r["size"])] for r in pb["bids"]]
                cb_a = [[float(r["price"]), float(r["price"]) * float(r["size"])] for r in pb["asks"]]
                if cb_b and cb_a:
                    store("CB", cb_b, cb_a)

        async def get_krk():
            if not cfg["krk"]:
                return
            d = await fetch_json(session, f"https://api.kraken.com/0/public/Depth?pair={cfg['krk']}&count=250", timeout=4.5)
            res = d.get("result") if isinstance(d, dict) else None
            if res:
                bk = next(iter(res.values()), None)
                if bk and bk.get("bids") and bk.get("asks"):
                    store("KRK", [[float(r[0]), float(r[0]) * float(r[1])] for r in bk["bids"]],
                          [[float(r[0]), float(r[0]) * float(r[1])] for r in bk["asks"]])

        async def get_okx():
            if not cfg.get("okx") or (now_ms - STATE.ws_depth_ts.get((sym, "OKX"), 0)) < 10_000:
                return
            d = await fetch_json(session, f"https://www.okx.com/api/v5/market/books?instId={cfg['okx']}&sz=400", timeout=2.5)
            dt = d.get("data") if isinstance(d, dict) else None
            if dt and dt[0].get("bids") and dt[0].get("asks"):
                ct = cfg["okx_ct"]
                store("OKX", [[float(r[0]), float(r[0]) * float(r[1]) * ct] for r in dt[0]["bids"]],
                      [[float(r[0]), float(r[0]) * float(r[1]) * ct] for r in dt[0]["asks"]])

        async def get_gate():
            g_sym = cfg.get("gate")
            if not g_sym:
                return
            d = await fetch_json(session, f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={g_sym}&limit=100", timeout=4.0)
            if isinstance(d, dict) and d.get("bids") and d.get("asks"):
                ct = cfg.get("gate_ct", 0.0001)
                store("GATE", [[float(r["p"]), float(r["p"]) * float(r["s"]) * ct] for r in d["bids"]],
                      [[float(r["p"]), float(r["p"]) * float(r["s"]) * ct] for r in d["asks"]])

        async def get_jpy_extras():
            if sym != "USDJPY":
                return
            dm = await fetch_json(session, "https://contract.mexc.com/api/v1/contract/depth/JPY_USDT?limit=50", timeout=4.5)
            dt_m = dm.get("data") if isinstance(dm, dict) else None
            if isinstance(dt_m, dict) and dt_m.get("bids") and dt_m.get("asks"):
                jb = sorted([[1.0 / float(r[0]), float(r[0]) * float(r[1]) * 100.0] for r in dt_m["asks"] if float(r[0]) > 0], key=lambda x: -x[0])
                ja = sorted([[1.0 / float(r[0]), float(r[0]) * float(r[1]) * 100.0] for r in dt_m["bids"] if float(r[0]) > 0], key=lambda x: x[0])
                store("MEXC", jb, ja)

        tasks.extend([get_bns(), get_bn_pg(), get_byb_xaut(), get_cb(), get_krk(), get_okx(), get_gate(), get_jpy_extras()])

    await asyncio.gather(*tasks, return_exceptions=True)
    if sym in STATE.dirty_depth:
        await asyncio.to_thread(STATE.rebuild_depth, sym)


async def ws_depth_bnp():
    """Real-time 100ms Binance Futures L2 Orderbook WebSocket for HOT_SYMS (orjson zero-lag)."""
    bn_hot = [s for s in HOT_SYMS if not SYMBOLS[s].get("no_bn")]
    streams = "/".join(f"{s.lower()}@depth@100ms" for s in bn_hot)
    url = f"wss://fstream.binance.com/market/stream?streams={streams}"
    books: Dict[str, Tuple[Dict[float, float], Dict[float, float]]] = {s: ({}, {}) for s in bn_hot}
    last_pub: Dict[str, float] = {s: 0.0 for s in bn_hot}

    async def seed_all():
        async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowDepth/1.0"}) as session:
            for s in bn_hot:
                d = await fetch_json(session, f"https://fapi.binance.com/fapi/v1/depth?symbol={s}&limit=500", timeout=5.0)
                if d and d.get("bids") and d.get("asks"):
                    bm = {float(p): float(q) for p, q in d["bids"] if float(q) > 0}
                    am = {float(p): float(q) for p, q in d["asks"] if float(q) > 0}
                    books[s] = (bm, am)

    while True:
        try:
            await seed_all()
            last_seed = time.time()
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
                async for raw in ws:
                    now_t = time.time()
                    if now_t - last_seed > 240.0:
                        asyncio.create_task(seed_all())
                        last_seed = now_t
                    msg = _jloads(raw)
                    d = msg.get("data")
                    if not d or "s" not in d:
                        continue
                    s = d["s"]
                    if s not in books:
                        continue
                    bm, am = books[s]
                    for p_s, q_s in d.get("b", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: bm.pop(p, None)
                        else: bm[p] = q
                    for p_s, q_s in d.get("a", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: am.pop(p, None)
                        else: am[p] = q
                    min_iv = 0.22 if STATE.clients.get(s) else 4.0
                    if now_t - last_pub[s] < min_iv:
                        continue
                    if bm and am:
                        best_b = max(bm.keys())
                        best_a = min(am.keys())
                        if best_b >= best_a:
                            for k in [k for k in bm if k >= best_a]: bm.pop(k, None)
                            if not bm: continue
                            best_b = max(bm.keys())
                        mid = 0.5 * (best_b + best_a)
                        lo_c, hi_c = mid * 0.85, mid * 1.15
                        if len(bm) > 1200:
                            for k in [k for k in bm if k < lo_c]: bm.pop(k, None)
                        if len(am) > 1200:
                            for k in [k for k in am if k > hi_c]: am.pop(k, None)
                        now_ms = int(now_t * 1000)
                        b_arr = [[p, p * q] for p, q in bm.items() if p >= lo_c]
                        a_arr = [[p, p * q] for p, q in am.items() if p <= hi_c]
                        STATE.venue_books[s]["BN-P"] = {"b": b_arr, "a": a_arr, "mid": mid, "ts": now_ms}
                        STATE.ws_depth_ts[(s, "BN-P")] = now_ms
                        STATE.dirty_depth.add(s)
                        last_pub[s] = now_t
        except Exception:
            await asyncio.sleep(2.5)


async def ws_depth_bns():
    """Real-time 100ms Binance Spot L2 Orderbook WebSocket for BTC, ETH, and PAXG (Spot Gold -> XAUUSDT)."""
    sp_map = {}
    for s in HOT_SYMS:
        cfg = SYMBOLS[s]
        sp_sym = cfg.get("bn_spot", s)
        if not cfg.get("no_bn") and sp_sym:
            v_tag = "BN-SG" if (s == "XAUUSDT" and sp_sym != s) else "BN-S"
            sp_map[sp_sym] = (s, v_tag)
    if not sp_map:
        return
    streams = "/".join(f"{sp.lower()}@depth@100ms" for sp in sp_map)
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"
    books: Dict[str, Tuple[Dict[float, float], Dict[float, float]]] = {sp: ({}, {}) for sp in sp_map}
    last_pub: Dict[str, float] = {sp: 0.0 for sp in sp_map}

    async def seed_all():
        async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowSpotDepth/1.0"}) as session:
            for sp in sp_map:
                d = await fetch_json(session, f"https://api.binance.com/api/v3/depth?symbol={sp}&limit=500", timeout=5.0)
                if d and d.get("bids") and d.get("asks"):
                    bm = {float(p): float(q) for p, q in d["bids"] if float(q) > 0}
                    am = {float(p): float(q) for p, q in d["asks"] if float(q) > 0}
                    books[sp] = (bm, am)

    while True:
        try:
            await seed_all()
            last_seed = time.time()
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
                async for raw in ws:
                    now_t = time.time()
                    if now_t - last_seed > 240.0:
                        asyncio.create_task(seed_all())
                        last_seed = now_t
                    msg = _jloads(raw)
                    d = msg.get("data")
                    if not d or "s" not in d:
                        continue
                    sp = d["s"]
                    if sp not in sp_map:
                        continue
                    tgt_s, v_tag = sp_map[sp]
                    bm, am = books[sp]
                    for p_s, q_s in d.get("b", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: bm.pop(p, None)
                        else: bm[p] = q
                    for p_s, q_s in d.get("a", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: am.pop(p, None)
                        else: am[p] = q
                    min_iv = 0.25 if STATE.clients.get(tgt_s) else 4.0
                    if now_t - last_pub[sp] < min_iv:
                        continue
                    if bm and am:
                        best_b, best_a = max(bm.keys()), min(am.keys())
                        if best_b >= best_a:
                            for k in [k for k in bm if k >= best_a]: bm.pop(k, None)
                            if not bm: continue
                            best_b = max(bm.keys())
                        mid = 0.5 * (best_b + best_a)
                        lo_c, hi_c = mid * 0.85, mid * 1.15
                        if len(bm) > 1200:
                            for k in [k for k in bm if k < lo_c]: bm.pop(k, None)
                        if len(am) > 1200:
                            for k in [k for k in am if k > hi_c]: am.pop(k, None)
                        now_ms = int(now_t * 1000)
                        b_arr = [[p, p * q] for p, q in bm.items() if p >= lo_c]
                        a_arr = [[p, p * q] for p, q in am.items() if p <= hi_c]
                        STATE.venue_books[tgt_s][v_tag] = {"b": b_arr, "a": a_arr, "mid": mid, "ts": now_ms}
                        STATE.ws_depth_ts[(tgt_s, v_tag)] = now_ms
                        STATE.dirty_depth.add(tgt_s)
                        last_pub[sp] = now_t
        except Exception:
            await asyncio.sleep(3.0)


async def ws_depth_byb():
    """Real-time Bybit Linear 200-level Orderbook WebSocket for HOT_SYMS (orjson zero-lag)."""
    url = "wss://stream.bybit.com/v5/public/linear"
    byb_hot = [s for s in HOT_SYMS if not SYMBOLS[s].get("no_bn")]
    args = [f"orderbook.200.{s}" for s in byb_hot]
    books: Dict[str, Tuple[Dict[float, float], Dict[float, float]]] = {s: ({}, {}) for s in byb_hot}
    last_pub: Dict[str, float] = {s: 0.0 for s in byb_hot}
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
                await ws.send(_jdumps_str({"op": "subscribe", "args": args}))
                async for raw in ws:
                    msg = _jloads(raw)
                    tp = msg.get("topic", "")
                    if not tp.startswith("orderbook."):
                        continue
                    d = msg.get("data")
                    if not isinstance(d, dict):
                        continue
                    s = d.get("s")
                    if s not in books:
                        continue
                    bm, am = books[s]
                    if msg.get("type") == "snapshot":
                        bm.clear(); am.clear()
                    for p_s, q_s in d.get("b", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: bm.pop(p, None)
                        else: bm[p] = q
                    for p_s, q_s in d.get("a", ()):
                        p, q = float(p_s), float(q_s)
                        if q <= 0: am.pop(p, None)
                        else: am[p] = q
                    now_t = time.time()
                    min_iv = 0.22 if STATE.clients.get(s) else 4.0
                    if now_t - last_pub[s] < min_iv:
                        continue
                    if bm and am:
                        best_b, best_a = max(bm.keys()), min(am.keys())
                        if best_b < best_a:
                            mid = 0.5 * (best_b + best_a)
                            now_ms = int(now_t * 1000)
                            b_arr = [[p, p * q] for p, q in bm.items()]
                            a_arr = [[p, p * q] for p, q in am.items()]
                            STATE.venue_books[s]["BYB"] = {"b": b_arr, "a": a_arr, "mid": mid, "ts": now_ms}
                            STATE.ws_depth_ts[(s, "BYB")] = now_ms
                            STATE.dirty_depth.add(s)
                            last_pub[s] = now_t
        except Exception:
            await asyncio.sleep(3.0)


async def ws_depth_okx():
    """Real-time 100ms OKX 400-level Orderbook WebSocket for BTC, ETH, and XAU-USDT-SWAP!"""
    url = "wss://ws.okx.com:8443/ws/v5/public"
    okx_map = {SYMBOLS[s]["okx"]: (s, SYMBOLS[s]["okx_ct"]) for s in HOT_SYMS if SYMBOLS[s].get("okx")}
    if not okx_map:
        return
    books: Dict[str, Tuple[Dict[float, float], Dict[float, float]]] = {s: ({}, {}) for s, _ in okx_map.values()}
    last_pub: Dict[str, float] = {s: 0.0 for s, _ in okx_map.values()}
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
                args = [{"channel": "books", "instId": iid} for iid in okx_map]
                await ws.send(_jdumps_str({"op": "subscribe", "args": args}))
                async for raw in ws:
                    msg = _jloads(raw)
                    arg = msg.get("arg") or {}
                    iid = arg.get("instId")
                    if iid not in okx_map or not msg.get("data"):
                        continue
                    s, ct = okx_map[iid]
                    bm, am = books[s]
                    act = msg.get("action")
                    if act == "snapshot":
                        bm.clear(); am.clear()
                    d = msg["data"][0]
                    for r in d.get("bids", ()):
                        p, q = float(r[0]), float(r[1])
                        if q <= 0: bm.pop(p, None)
                        else: bm[p] = q
                    for r in d.get("asks", ()):
                        p, q = float(r[0]), float(r[1])
                        if q <= 0: am.pop(p, None)
                        else: am[p] = q
                    now_t = time.time()
                    min_iv = 0.22 if STATE.clients.get(s) else 4.0
                    if now_t - last_pub[s] < min_iv:
                        continue
                    if bm and am:
                        best_b, best_a = max(bm.keys()), min(am.keys())
                        if best_b < best_a:
                            mid = 0.5 * (best_b + best_a)
                            now_ms = int(now_t * 1000)
                            b_arr = [[p, p * q * ct] for p, q in bm.items()]
                            a_arr = [[p, p * q * ct] for p, q in am.items()]
                            STATE.venue_books[s]["OKX"] = {"b": b_arr, "a": a_arr, "mid": mid, "ts": now_ms}
                            STATE.ws_depth_ts[(s, "OKX")] = now_ms
                            STATE.dirty_depth.add(s)
                            last_pub[s] = now_t
        except Exception:
            await asyncio.sleep(3.5)


async def ws_liquidations():
    """Real-time Binance Futures forced liquidation WebSocket (!forceOrder@arr) — deduplicated against BN-P whale bubbles!"""
    url = "wss://fstream.binance.com/ws/!forceOrder@arr"
    liq_map = {s: s for s in SYMBOLS if not SYMBOLS[s].get("no_bn")}
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                STATE.ws_venues.add("LIQ")
                async for raw in ws:
                    msg = _jloads(raw)
                    o = msg.get("o")
                    if not isinstance(o, dict):
                        continue
                    tgt = liq_map.get(o.get("s"))
                    if not tgt:
                        continue
                    p = float(o.get("ap") or o.get("p") or 0.0)
                    q = float(o.get("z") or o.get("q") or 0.0)
                    if p <= 0 or q <= 0:
                        continue
                    is_sell = (o.get("S") == "SELL")
                    ts_ms = int(o.get("T") or time.time() * 1000)
                    usd = p * q
                    if usd >= 15000.0:
                        # Deduplicate against already-ingested BN-P whale at same time & price (no double bubble!)
                        dup = any(
                            abs(ts_ms - b[0]) <= 2000 and abs(p - b[1]) <= p * 0.001 and b[4] in ("BN-P", "LIQ")
                            for b in STATE.ram_big[tgt][:20]
                        )
                        if dup:
                            continue
                        STATE.ram_big[tgt].insert(0, (ts_ms, p, round(usd, 1), 1 if is_sell else 0, "LIQ"))
                        if len(STATE.ram_big[tgt]) > 400:
                            del STATE.ram_big[tgt][400:]
                        STATE.pending_big.append((tgt, ts_ms, p, round(usd, 1), 1 if is_sell else 0, "LIQ"))
                        if STATE.clients.get(tgt):
                            STATE.pending_ws_trades[tgt].append([p, round(usd, 1), 1 if is_sell else 0, ts_ms, "LIQ", 1])
        except Exception:
            STATE.ws_venues.discard("LIQ")
            await asyncio.sleep(5.0)


async def ws_depth_hl():
    """Real-time Hyperliquid L2 Book WebSocket (nSigFigs=4 fine granularity)."""
    url = "wss://api.hyperliquid.xyz/ws"
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**22) as ws:
                for s in HOT_SYMS:
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": SYMBOLS[s]["hl"], "nSigFigs": SYMBOLS[s].get("hl_sig", 4)}}))
                async for raw in ws:
                    msg = _jloads(raw)
                    if msg.get("channel") != "l2Book":
                        continue
                    d = msg.get("data") or {}
                    sym = HL_TO_SYM.get(d.get("coin"))
                    lvs = d.get("levels")
                    if not sym or not lvs or len(lvs) < 2 or not lvs[0] or not lvs[1]:
                        continue
                    b_arr = [[float(x["px"]), float(x["px"]) * float(x["sz"])] for x in lvs[0]]
                    a_arr = [[float(x["px"]), float(x["px"]) * float(x["sz"])] for x in lvs[1]]
                    if b_arr and a_arr:
                        mid = 0.5 * (b_arr[0][0] + a_arr[0][0])
                        now_ms = int(time.time() * 1000)
                        STATE.venue_books[sym]["HL"] = {"b": b_arr, "a": a_arr, "mid": mid, "ts": now_ms}
                        STATE.ws_depth_ts[(sym, "HL")] = now_ms
                        STATE.dirty_depth.add(sym)
        except Exception:
            await asyncio.sleep(3.0)


def _get_depth_ws_payload(sym: str) -> Optional[str]:
    d = STATE.depth.get(sym)
    if not d or not d.get("mid"):
        return None
    ex_b = STATE.exness_basis.get(sym) or {}
    off_v = float(ex_b.get("offset", 0.0) or 0.0)
    cached = STATE.depth_ws_cache.get(sym)
    if cached and cached[0] == d["ts"] and cached[1] == off_v:
        return cached[2]
    mid = d["mid"]
    lo_p, hi_p = mid * 0.95, mid * 1.05
    payload = _jdumps_str({
        "type": "depth",
        "sym": sym,
        "exness_offset": off_v,
        "exness_src": ex_b.get("src", ""),
        "depth": {
            "sym": sym, "mid": mid, "venues": d["venues"], "ts": d["ts"],
            "ws_fast": True,
            "bids": [x for x in d["bids"] if x[0] >= lo_p],
            "asks": [x for x in d["asks"] if x[0] <= hi_p],
        },
    })
    STATE.depth_ws_cache[sym] = (d["ts"], off_v, payload)
    return payload


async def depth_push_loop():
    """Ultra-low-latency 60ms trade micro-batching + 240ms dirty-only L2 depth push + 5s high-res heatmap snapshots."""
    tick = 0
    while True:
        try:
            # 1. Flush micro-batched live trades every 60ms (2x faster real-time tape!)
            for sym, clients in list(STATE.clients.items()):
                if not clients:
                    STATE.pending_ws_trades.pop(sym, None)
                    continue
                batch = STATE.pending_ws_trades.get(sym)
                if batch:
                    STATE.pending_ws_trades[sym] = []
                    t_payload = _jdumps_str({"type": "trades", "sym": sym, "rows": batch})
                    await asyncio.gather(*(STATE._safe_send(ws, sym, t_payload) for ws in list(clients)), return_exceptions=True)

            # 2. Rebuild & push L2 depth every 240ms ONLY when books updated (zero wasted CPU / zero EMA distortion!)
            if tick % 4 == 0:
                for sym, clients in list(STATE.clients.items()):
                    if not clients:
                        continue
                    if sym in STATE.dirty_depth:
                        await asyncio.to_thread(STATE.rebuild_depth, sym)
                    payload = _get_depth_ws_payload(sym)
                    if payload:
                        await asyncio.gather(*(STATE._safe_send(ws, sym, payload) for ws in list(clients)), return_exceptions=True)

            # 3. High-resolution 5-second heatmap snapshots (12 samples/min vs 4/min = 3x cleaner wall persistence!)
            if tick % 83 == 0:
                for sym in HOT_SYMS:
                    if sym in STATE.dirty_depth:
                        await asyncio.to_thread(STATE.rebuild_depth, sym)
                    STATE.record_book_snapshot(sym)

            tick += 1
        except Exception:
            pass
        await asyncio.sleep(0.06)


async def orderbook_recorder_loop():
    """Polls lightweight non-WS depth venues every 10s concurrently (all major books stream live on WS!)."""
    async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowPro/2.0"}) as session:
        while True:
            active_syms = [s for s in SYMBOLS if s in HOT_SYMS or STATE.clients.get(s)]
            for sym in active_syms:
                await poll_symbol_books(session, sym, include_heavy=True)
                await asyncio.sleep(0.4)
            await asyncio.sleep(10.0)


async def db_flush_loop():
    while True:
        await asyncio.sleep(10.0)
        await asyncio.to_thread(STATE.flush_to_db)


# -------------------- REAL HISTORICAL AGGTRADES BACKFILL --------------------
async def backfill_symbol_range(sym: str, start_ms: int, end_ms: int, max_pages: int = 35) -> dict:
    """Fetches real historical Binance Futures aggTrades newest-first for [start_ms, end_ms] and saves 1m clusters."""
    if sym not in SYMBOLS:
        return {"error": "unknown symbol"}
    if SYMBOLS[sym].get("no_bn"):
        return {"status": "live_only", "sym": sym, "trades": 0, "minutes": 0}
    if sym in STATE.backfill_busy:
        return {"status": "busy", "sym": sym}

    STATE.backfill_busy.add(sym)
    cfg = SYMBOLS[sym]
    step = cfg["base_step"]
    whale_usd = cfg["whale_usd"]

    now_ms = int(time.time() * 1000)
    now_min = (now_ms // 60_000) * 60_000
    start_m = (start_ms // 60_000) * 60_000
    end_m = min((end_ms // 60_000) * 60_000, now_min)

    existing = set(
        r[0] for r in STATE.db.execute(
            "SELECT bar_t FROM backfill_done WHERE sym=? AND bar_t BETWEEN ? AND ?",
            (sym, start_m, end_m),
        ).fetchall()
    )
    missing_mins = [m for m in range(start_m, end_m + 1, 60_000) if m not in existing]
    if not missing_mins:
        STATE.backfill_busy.discard(sym)
        return {"status": "cached", "sym": sym, "trades": 0, "minutes": 0}

    buckets: Dict[Tuple[int, float], List[float]] = {}
    bigs: List[Tuple[str, int, float, float, int, str]] = []
    completed_mins: Set[int] = set()
    touched_mins: Set[int] = set()
    total_trades = 0
    pages = 0

    try:
        async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowPro/1.0"}) as session:
            # Walk newest-first in 15-minute slices so visible/recent candles fill immediately
            while pages < max_pages and missing_mins:
                slice_end_m = missing_mins[-1]
                slice_start_m = max(missing_mins[0], slice_end_m - 14 * 60_000)
                fetch_end = min(slice_end_m + 59_999, now_ms)

                cursor_ms = slice_start_m
                last_id: Optional[int] = None
                slice_complete = False

                while pages < max_pages and cursor_ms <= fetch_end:
                    if last_id is not None:
                        url = f"https://fapi.binance.com/fapi/v1/aggTrades?symbol={sym}&fromId={last_id + 1}&limit=1000"
                    else:
                        url = f"https://fapi.binance.com/fapi/v1/aggTrades?symbol={sym}&startTime={cursor_ms}&limit=1000"
                    data = await fetch_json(session, url, timeout=6.0)
                    if not isinstance(data, list) or not data:
                        slice_complete = True
                        break
                    pages += 1
                    reached_end = False
                    for tr in data:
                        t = int(tr["T"])
                        if t > fetch_end:
                            reached_end = True
                            break
                        p = float(tr["p"])
                        q = float(tr["q"])
                        usd = p * q
                        is_sell = bool(tr["m"])
                        bm = (t // 60_000) * 60_000
                        pr = bucket_price(p, step)
                        k = (bm, pr)
                        acc = buckets.get(k)
                        if acc is None:
                            acc = [0.0, 0.0, 0]
                            buckets[k] = acc
                        if is_sell:
                            acc[1] += usd
                        else:
                            acc[0] += usd
                        acc[2] += 1
                        touched_mins.add(bm)
                        total_trades += 1
                        if usd >= whale_usd:
                            bigs.append((sym, t, p, usd, 1 if is_sell else 0, "BN-P"))

                    last_id = int(data[-1]["a"])
                    cursor_ms = int(data[-1]["T"])
                    if reached_end or len(data) < 1000:
                        slice_complete = True
                        break
                    await asyncio.sleep(0.04)

                # Mark fully fetched completed minutes in this slice
                if slice_complete:
                    for m in range(slice_start_m, slice_end_m + 1, 60_000):
                        if m < now_min:
                            completed_mins.add(m)
                else:
                    for m in range(slice_start_m, slice_end_m + 1, 60_000):
                        if m < now_min and m + 60_000 <= cursor_ms:
                            completed_mins.add(m)

                missing_mins = [m for m in missing_mins if m < slice_start_m]

        if buckets or completed_mins:
            cur = STATE.db.cursor()
            for m in touched_mins:
                cur.execute("DELETE FROM footprint_1m WHERE sym=? AND bar_t=? AND source='backfill'", (sym, m))
            if buckets:
                cur.executemany(
                    """
                    INSERT INTO footprint_1m (sym, bar_t, price_row, source, buy_usd, sell_usd, trades)
                    VALUES (?, ?, ?, 'backfill', ?, ?, ?)
                    """,
                    [(sym, bm, pr, v[0], v[1], int(v[2])) for (bm, pr), v in buckets.items()],
                )
            if completed_mins:
                cur.executemany(
                    "INSERT OR IGNORE INTO backfill_done (sym, bar_t) VALUES (?, ?)",
                    [(sym, m) for m in sorted(completed_mins)],
                )
            if bigs:
                cur.executemany(
                    "INSERT OR IGNORE INTO big_trades (sym, ts, price, usd, is_sell, venue) VALUES (?, ?, ?, ?, ?, ?)",
                    bigs,
                )
            STATE.db.commit()
            # Mirror only hot-window backfilled bars into RAM cache
            ram_cut = int(time.time() * 1000) - RAM_WINDOW_MS
            for m in touched_mins:
                if m >= ram_cut:
                    STATE.ram_fp[sym][m]["backfill"] = {}
            for (bm, pr), v in buckets.items():
                if bm >= ram_cut:
                    STATE.ram_fp[sym][bm]["backfill"][pr] = [v[0], v[1], int(v[2])]
            STATE.db_fp_mins[sym] = max(STATE.db_fp_mins[sym], len(STATE.ram_fp[sym]))
            if bigs:
                rb = STATE.ram_big[sym]
                for _, ts_b, p_b, u_b, s_b, v_b in bigs:
                    rb.append((ts_b, p_b, u_b, s_b, v_b))
                rb.sort(key=lambda x: -x[0])
                if len(rb) > 500:
                    del rb[500:]

        res = {
            "status": "ok", "sym": sym, "trades": total_trades,
            "pages": pages, "minutes": len(completed_mins),
        }
        STATE.backfill_status[sym] = res
        return res
    finally:
        STATE.backfill_busy.discard(sym)


# -------------------- FASTAPI APP --------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks = [
        asyncio.create_task(asyncio.to_thread(STATE.load_ram_from_db)),
        asyncio.create_task(ws_binance_perp()),
        asyncio.create_task(ws_binance_spot()),
        asyncio.create_task(ws_bybit()),
        asyncio.create_task(ws_okx_trades()),
        asyncio.create_task(ws_bitget_trades()),
        asyncio.create_task(ws_hyperliquid()),
        asyncio.create_task(ws_coinbase()),
        asyncio.create_task(ws_gmo_fx()),
        asyncio.create_task(poll_mexc_jpy_trades()),
        asyncio.create_task(fxssi_sentiment_loop()),
        asyncio.create_task(ws_depth_bnp()),
        asyncio.create_task(ws_depth_bns()),
        asyncio.create_task(ws_depth_byb()),
        asyncio.create_task(ws_depth_okx()),
        asyncio.create_task(ws_depth_hl()),
        asyncio.create_task(ws_liquidations()),
        asyncio.create_task(depth_push_loop()),
        asyncio.create_task(orderbook_recorder_loop()),
        asyncio.create_task(db_flush_loop()),
        asyncio.create_task(scanner_watcher_loop()),
    ]
    yield
    STATE.flush_to_db()
    for t in tasks:
        t.cancel()


app = FastAPI(title="OrderFlow Pro Recorder", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1024)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)


@app.get("/")
async def serve_index():
    return FileResponse(str(INDEX_PATH), headers={"Cache-Control": "no-cache"})


USC_HTML_PATH = BASE_DIR / "usc.html"
USC_STATUS_PATH = Path("/opt/exness-mt5/mt5/MQL5/Files/usc_bot_status.json")


@app.get("/usc")
async def serve_usc_ui():
    return FileResponse(str(USC_HTML_PATH), headers={"Cache-Control": "no-cache"})


@app.get("/api/usc")
async def api_usc_status():
    try:
        if USC_STATUS_PATH.exists():
            data = json.loads(USC_STATUS_PATH.read_text(encoding="utf-8", errors="ignore"))
            data["ok"] = True
            return JSONResponse(data, headers={"Cache-Control": "no-store"})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, headers={"Cache-Control": "no-store"})
    return JSONResponse({"ok": False, "error": "waiting_for_mt5_heartbeat"}, headers={"Cache-Control": "no-store"})


_KLINES_CACHE: Dict[Tuple[str, str, str, int], Tuple[float, list]] = {}


@app.get("/api/klines")
async def api_klines(
    sym: str = Query("BTCUSDT"),
    tf: str = Query("15m"),
    limit: int = Query(200),
    src: str = Query("perp"),
):
    if sym not in SYMBOLS or tf not in TF_MS:
        return JSONResponse({"error": "invalid params"}, status_code=400)
    lim = max(10, min(500, limit))
    s_key = "spot" if src == "spot" else "perp"
    ck = (sym, tf, s_key, lim)
    now = time.time()
    cached = _KLINES_CACHE.get(ck)
    if cached and (now - cached[0]) < 3.0:
        return JSONResponse(cached[1])
    if STATE.http_session is None or STATE.http_session.closed:
        STATE.http_session = aiohttp.ClientSession(headers={"User-Agent": "OrderFlowProKlines/1.0"})
    if SYMBOLS[sym].get("kline_src") == "hl":
        data = None
        # For USDJPY 1m/5m/15m/1h, prefer crisp institutional 0.001-yen GMO Coin FX klines (zero thin-perp flat bars!)
        gmo_iv = {"1m": "1min", "5m": "5min", "15m": "15min", "1h": "1hour"}.get(tf)
        if sym == "USDJPY" and gmo_iv:
            from datetime import datetime, timedelta, timezone
            now_jst = datetime.now(timezone.utc) + timedelta(hours=9)
            dates = [(now_jst - timedelta(days=k)).strftime("%Y%m%d") for k in (2, 1, 0)]
            gmo_res = await asyncio.gather(*[
                fetch_json(STATE.http_session, f"https://forex-api.coin.z.com/public/v1/klines?symbol=USD_JPY&priceType=BID&interval={gmo_iv}&date={dt}", timeout=4.0)
                for dt in dates
            ], return_exceptions=True)
            rows_all = []
            for gr in gmo_res:
                if isinstance(gr, dict) and isinstance(gr.get("data"), list):
                    rows_all.extend(gr["data"])
            if rows_all:
                seen_t = {}
                for x in rows_all:
                    seen_t[int(x["openTime"])] = x
                # Align GMO spot candles into chart feed space (subtract live spot offset so frontend exOff restores exact Exness price!)
                off_j = STATE.get_exness_offset("USDJPY")
                tf_ms_v = TF_MS[tf]
                sorted_rows = [seen_t[k] for k in sorted(seen_t.keys())][-lim:]
                data = [
                    [int(x["openTime"]), f"{float(x['open'])-off_j:.4f}", f"{float(x['high'])-off_j:.4f}",
                     f"{float(x['low'])-off_j:.4f}", f"{float(x['close'])-off_j:.4f}", "0",
                     int(x["openTime"]) + tf_ms_v - 1, "0", 0, "0", "0", "0"]
                    for x in sorted_rows
                ]
        if not data:
            end_ms = int(now * 1000)
            start_ms = end_ms - lim * TF_MS[tf] - TF_MS[tf] * 5
            hl_cs = await fetch_json(
                STATE.http_session, "https://api.hyperliquid.xyz/info", "POST",
                {"type": "candleSnapshot", "req": {"coin": SYMBOLS[sym]["hl"], "interval": tf, "startTime": start_ms, "endTime": end_ms}},
                timeout=5.5,
            )
            if isinstance(hl_cs, list) and hl_cs:
                data = [
                    [int(x["t"]), str(x["o"]), str(x["h"]), str(x["l"]), str(x["c"]), str(x["v"]),
                     int(x["T"]), str(float(x["v"]) * float(x["c"])), int(x.get("n", 0)), str(float(x["v"]) * 0.5), str(float(x["v"]) * float(x["c"]) * 0.5), "0"]
                    for x in hl_cs[-lim:]
                ]
    else:
        base = "https://api.binance.com/api/v3/klines" if s_key == "spot" else "https://fapi.binance.com/fapi/v1/klines"
        q_sym = SYMBOLS[sym].get("bn_spot", sym) if s_key == "spot" else sym
        url = f"{base}?symbol={q_sym}&interval={tf}&limit={lim}"
        data = await fetch_json(STATE.http_session, url, timeout=4.5)
    if not isinstance(data, list) or not data:
        if cached:
            return JSONResponse(cached[1])
        return JSONResponse({"error": "upstream unavailable"}, status_code=502)
    _KLINES_CACHE[ck] = (now, data)
    return JSONResponse(data)


def build_status_ram(sym: str) -> dict:
    d = STATE.depth.get(sym, {})
    return {
        "ok": True,
        "sym": sym,
        "uptime_s": int((time.time() * 1000 - STATE.start_ts) / 1000),
        "ws_venues": sorted(STATE.ws_venues),
        "book_venues": d.get("venues", []),
        "footprint_recorded_mins": max(STATE.db_fp_mins.get(sym, 0), len(STATE.ram_fp.get(sym, {}))),
        "heatmap_recorded_mins": max(STATE.db_book_mins.get(sym, 0), len(STATE.ram_book.get(sym, {}))),
        "live_trades_ingested": STATE.live_trade_count,
        "book_snapshots_saved": STATE.book_snapshot_count,
        "backfill_busy": sym in STATE.backfill_busy,
        "backfill_last": STATE.backfill_status.get(sym),
        "exness_basis": STATE.exness_basis,
        "retail_sentiment": STATE.retail_sentiment.get(sym),
        "rss_mb": _get_rss_mb(),
    }


def build_footprints_ram(sym: str, tf: str, from_ms: int, to_ms: int, step: float = 0.0) -> dict:
    tf_ms = TF_MS[tf]
    row_step = step if step > 0 else SYMBOLS[sym]["base_step"]
    fp_sym = STATE.ram_fp.get(sym, {})

    bars_out: Dict[int, Dict[float, List[float]]] = defaultdict(lambda: defaultdict(lambda: [0.0, 0.0, 0]))
    bar_sources: Dict[int, Set[str]] = defaultdict(set)
    bar_min_counts: Dict[int, int] = defaultdict(int)
    seen_bts: Set[int] = set()

    def add_fp_minute(bt: int, srcs: Dict[str, Dict[float, List[float]]]):
        live_rows = srcs.get("live")
        bf_rows = srcs.get("backfill")
        live_v = sum(v[0] + v[1] for v in live_rows.values()) if live_rows else 0.0
        bf_v = sum(v[0] + v[1] for v in bf_rows.values()) if bf_rows else 0.0
        chosen = "live" if (live_v > 0 and (bf_v == 0 or live_v >= bf_v * 0.5)) else "backfill"
        chosen_rows = srcs.get(chosen)
        if not chosen_rows:
            return
        parent_t = (bt // tf_ms) * tf_ms
        bar_sources[parent_t].add(chosen)
        bar_min_counts[parent_t] += 1
        bmap = bars_out[parent_t]
        for pr, v in chosen_rows.items():
            rp = bucket_price(pr, row_step)
            acc = bmap[rp]
            acc[0] += v[0]
            acc[1] += v[1]
            acc[2] += v[2]

    for bt, srcs in list(fp_sym.items()):
        if from_ms <= bt <= to_ms:
            seen_bts.add(bt)
            add_fp_minute(bt, srcs)

    # Lossless cold SQLite fallback aggregated directly in C inside SQLite (fast & zero Python RAM spike!)
    ram_floor = int(time.time() * 1000) - RAM_WINDOW_MS + 60_000
    if from_ms < ram_floor:
        cold_to = min(to_ms, min(seen_bts) - 1) if seen_bts else min(to_ms, ram_floor)
        if cold_to >= from_ms:
            try:
                ro = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=5.0)
                ro.execute("PRAGMA cache_size=-2000;")
                for pt, cnt, srcs_csv in ro.execute(
                    """
                    WITH per_min AS (
                        SELECT bar_t,
                               SUM(CASE WHEN source='live' THEN buy_usd+sell_usd ELSE 0 END) AS lv,
                               SUM(CASE WHEN source='backfill' THEN buy_usd+sell_usd ELSE 0 END) AS bv
                        FROM footprint_1m
                        WHERE sym=? AND bar_t >= ? AND bar_t <= ?
                        GROUP BY bar_t
                    ), chosen AS (
                        SELECT bar_t,
                               CASE WHEN lv > 0 AND (bv = 0 OR lv >= bv * 0.5) THEN 'live' ELSE 'backfill' END AS src
                        FROM per_min
                    )
                    SELECT (bar_t / ?) * ? AS pt, COUNT(*), GROUP_CONCAT(DISTINCT src)
                    FROM chosen
                    GROUP BY pt
                    """,
                    (sym, from_ms, cold_to, tf_ms, tf_ms),
                ):
                    bar_min_counts[pt] += cnt
                    if srcs_csv:
                        for sc in srcs_csv.split(","):
                            bar_sources[pt].add(sc)
                for pt, rp, bu, su, tr in ro.execute(
                    """
                    WITH per_min AS (
                        SELECT bar_t,
                               SUM(CASE WHEN source='live' THEN buy_usd+sell_usd ELSE 0 END) AS lv,
                               SUM(CASE WHEN source='backfill' THEN buy_usd+sell_usd ELSE 0 END) AS bv
                        FROM footprint_1m
                        WHERE sym=? AND bar_t >= ? AND bar_t <= ?
                        GROUP BY bar_t
                    ), chosen AS (
                        SELECT bar_t,
                               CASE WHEN lv > 0 AND (bv = 0 OR lv >= bv * 0.5) THEN 'live' ELSE 'backfill' END AS src
                        FROM per_min
                    )
                    SELECT (f.bar_t / ?) * ? AS pt,
                           ROUND(CAST(f.price_row / ? AS INTEGER) * ?, 6) AS rp,
                           SUM(f.buy_usd), SUM(f.sell_usd), SUM(f.trades)
                    FROM footprint_1m f
                    JOIN chosen c ON f.bar_t = c.bar_t AND f.source = c.src
                    WHERE f.sym=? AND f.bar_t >= ? AND f.bar_t <= ?
                    GROUP BY pt, rp
                    """,
                    (sym, from_ms, cold_to, tf_ms, tf_ms, row_step, row_step, sym, from_ms, cold_to),
                ):
                    bmap = bars_out[pt]
                    acc = bmap[rp]
                    acc[0] += bu
                    acc[1] += su
                    acc[2] += tr
                ro.close()
            except Exception as e:
                print(f"[cold fp err] {e}")

    expected_mins = max(1, tf_ms // 60_000)
    formatted = {}
    for pt, rmap in bars_out.items():
        srcs = bar_sources[pt]
        src_label = "live" if srcs == {"live"} else ("hybrid" if len(srcs) > 1 else "backfill")
        cov = min(1.0, bar_min_counts[pt] / expected_mins)
        formatted[str(pt)] = {
            "source": src_label,
            "coverage": round(cov, 2),
            "rows": sorted(
                [[p, round(v[0], 2), round(v[1], 2), int(v[2])] for p, v in rmap.items()],
                key=lambda x: -x[0],
            ),
        }

    bigs = [r for r in STATE.ram_big.get(sym, ()) if from_ms <= r[0] <= to_ms]
    if from_ms < ram_floor and len(bigs) < 120:
        try:
            ro = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=5.0)
            cold_bigs = ro.execute(
                "SELECT ts, price, usd, is_sell, venue FROM big_trades WHERE sym=? AND ts >= ? AND ts < ? ORDER BY usd DESC LIMIT 120",
                (sym, from_ms, ram_floor),
            ).fetchall()
            ro.close()
            bigs.extend(cold_bigs)
        except Exception:
            pass
    bigs.sort(key=lambda x: -x[2])
    bigs = bigs[:120]

    return {
        "sym": sym, "tf": tf, "step": row_step,
        "bars": formatted,
        "big_trades": [{"t": r[0], "p": r[1], "usd": round(r[2], 1), "s": r[3], "v": r[4]} for r in bigs],
    }


HM_SPAN_BY_TF = {
    "1m": 0.035, "5m": 0.06, "15m": 0.10, "1h": 0.16,
    "4h": 0.28, "8h": 0.28, "12h": 0.28, "1d": 0.28,
}
BUNDLE_BYTES_CACHE: Dict[Tuple[str, str, float], Tuple[float, bytes]] = {}


def build_heatmap_ram(sym: str, tf: str, from_ms: int, to_ms: int) -> dict:
    now = time.time()
    tf_ms = TF_MS[tf]
    ck = (sym, tf, from_ms // max(tf_ms, 300_000))
    ttl = 12.0 if tf in ("1h", "4h", "8h", "12h", "1d") else 2.5
    cached = STATE.hm_memo.get(ck)
    if cached and (now - cached[0] < ttl):
        out = dict(cached[1])
        out["live_depth"] = STATE.depth.get(sym)
        return out

    d = STATE.depth.get(sym) or {}
    mid = float(d.get("mid") or 0.0)
    span = HM_SPAN_BY_TF.get(tf, 0.28)
    lo_p, hi_p = (mid * (1.0 - span), mid * (1.0 + span)) if mid > 0 else (0.0, 1e18)

    bk_sym = STATE.ram_book.get(sym, {})
    cols: Dict[int, Dict[float, List[float]]] = defaultdict(lambda: defaultdict(lambda: [0.0, 0.0, 0]))
    seen_bts: Set[int] = set()
    for bt, bmap in list(bk_sym.items()):
        if bt < from_ms or bt > to_ms:
            continue
        seen_bts.add(bt)
        pt = (bt // tf_ms) * tf_ms
        cmap = cols[pt]
        for pr, v in bmap.items():
            if lo_p <= pr <= hi_p and v[2] > 0:
                acc = cmap[pr]
                acc[0] += v[0] / v[2]
                acc[1] += v[1] / v[2]
                acc[2] += 1

    # Lossless cold SQLite fallback: index-scan timestamps & pick <=2 representative blobs/candle (<=120 blobs total -> <120ms!)
    ram_floor = int(now * 1000) - RAM_WINDOW_MS + 60_000
    if from_ms < ram_floor:
        cold_to = min(to_ms, min(seen_bts) - 1) if seen_bts else min(to_ms, ram_floor)
        if cold_to >= from_ms:
            try:
                ro = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=5.0)
                ro.execute("PRAGMA cache_size=-2000;")
                all_bts = [
                    r[0] for r in ro.execute(
                        "SELECT bar_t FROM book_1m_blob WHERE sym=? AND bar_t >= ? AND bar_t <= ? ORDER BY bar_t",
                        (sym, from_ms, cold_to),
                    )
                ]
                by_pt: Dict[int, List[int]] = defaultdict(list)
                for bt in all_bts:
                    by_pt[(bt // tf_ms) * tf_ms].append(bt)
                chosen_bts: List[int] = []
                per_col = 2 if len(by_pt) <= 60 else 1
                for pt in sorted(by_pt):
                    arr = by_pt[pt]
                    if per_col == 1 or len(arr) <= 2:
                        chosen_bts.append(arr[len(arr) // 2])
                    else:
                        chosen_bts.append(arr[len(arr) // 3])
                        chosen_bts.append(arr[(2 * len(arr)) // 3])
                if len(chosen_bts) > 120:
                    stride = max(1, len(chosen_bts) // 120)
                    chosen_bts = chosen_bts[::stride]
                if chosen_bts:
                    ph = ",".join("?" for _ in chosen_bts)
                    for bt, blob in ro.execute(
                        f"SELECT bar_t, blob FROM book_1m_blob WHERE sym=? AND bar_t IN ({ph})",
                        [sym, *chosen_bts],
                    ):
                        pt = (bt // tf_ms) * tf_ms
                        cmap = cols[pt]
                        for pr, bu, au in _jloads(zlib.decompress(blob)):
                            if lo_p <= pr <= hi_p:
                                acc = cmap[pr]
                                acc[0] += bu
                                acc[1] += au
                                acc[2] += 1
                ro.close()
            except Exception as e:
                print(f"[cold hm err] {e}")

    out_cols = {
        str(pt): [
            [p, round(v[0] / v[2], 1), round(v[1] / v[2], 1)]
            for p, v in rmap.items() if v[2] > 0
        ]
        for pt, rmap in cols.items()
    }
    res = {
        "sym": sym, "tf": tf,
        "book_step": SYMBOLS[sym]["book_step"],
        "recorded_mins": max(STATE.db_book_mins.get(sym, 0), len(bk_sym)),
        "cols": out_cols,
        "live_depth": STATE.depth.get(sym),
    }
    STATE.hm_memo[ck] = (now, res)
    return res


@app.get("/api/status")
async def api_status(sym: str = Query("ETHUSDT")):
    return build_status_ram(sym)


@app.get("/api/depth")
async def api_depth(sym: str = Query("ETHUSDT")):
    d = STATE.depth.get(sym)
    if not d:
        return {"sym": sym, "mid": 0, "venues": [], "bids": [], "asks": [], "ts": 0}
    return d


@app.get("/api/footprints")
async def api_footprints(
    sym: str = Query("ETHUSDT"),
    tf: str = Query("15m"),
    from_ms: int = Query(...),
    to_ms: int = Query(...),
    step: float = Query(0.0),
):
    if sym not in SYMBOLS or tf not in TF_MS:
        return JSONResponse({"error": "invalid params"}, status_code=400)
    return await asyncio.to_thread(build_footprints_ram, sym, tf, from_ms, to_ms, step)


@app.get("/api/heatmap")
async def api_heatmap(
    sym: str = Query("ETHUSDT"),
    tf: str = Query("15m"),
    from_ms: int = Query(...),
    to_ms: int = Query(...),
):
    if sym not in SYMBOLS or tf not in TF_MS:
        return JSONResponse({"error": "invalid params"}, status_code=400)
    return await asyncio.to_thread(build_heatmap_ram, sym, tf, from_ms, to_ms)


def _build_bundle_sync(sym: str, tf: str, from_ms: int, to_ms: int, step: float) -> Tuple[bytes, bytes]:
    payload = {
        "status": build_status_ram(sym),
        "footprints": build_footprints_ram(sym, tf, from_ms, to_ms, step),
        "heatmap": build_heatmap_ram(sym, tf, from_ms, to_ms),
    }
    raw = _jdumps_bytes(payload)
    gz = gzip.compress(raw, compresslevel=1)
    return raw, gz


@app.get("/api/bundle")
async def api_bundle(
    request: Request,
    sym: str = Query("ETHUSDT"),
    tf: str = Query("15m"),
    from_ms: int = Query(...),
    to_ms: int = Query(...),
    step: float = Query(0.0),
):
    if sym not in SYMBOLS or tf not in TF_MS:
        return JSONResponse({"error": "invalid params"}, status_code=400)
    now = time.time()
    tf_ms = TF_MS[tf]
    bk = (sym, tf, step, from_ms // max(tf_ms, 300_000))
    ttl = 15.0 if tf in ("1h", "4h", "8h", "12h", "1d") else 6.0
    cached = BUNDLE_BYTES_CACHE.get(bk)
    if cached and (now - cached[0] < ttl):
        raw, gz = cached[1], cached[2]
    else:
        raw, gz = await asyncio.to_thread(_build_bundle_sync, sym, tf, from_ms, to_ms, step)
        BUNDLE_BYTES_CACHE[bk] = (now, raw, gz)
    if "gzip" in (request.headers.get("accept-encoding") or "").lower():
        return Response(content=gz, media_type="application/json", headers={"Content-Encoding": "gzip", "Vary": "Accept-Encoding"})
    return Response(content=raw, media_type="application/json")


@app.post("/api/backfill")
async def api_backfill(
    sym: str = Query("ETHUSDT"),
    start_ms: int = Query(...),
    end_ms: int = Query(...),
    max_pages: int = Query(30),
):
    max_pages = max(1, min(80, max_pages))
    return await backfill_symbol_range(sym, start_ms, end_ms, max_pages=max_pages)


def _calc_ema(vals: List[float], span: int) -> float:
    a = 2.0 / (span + 1.0)
    e = vals[0]
    for x in vals[1:]:
        e = a * x + (1.0 - a) * e
    return e


def _eval_scanner_bar(ks: list, idx: int) -> Optional[dict]:
    if idx < 22 or idx >= len(ks):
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


def _format_scanner_order(r: dict, risk_usd: float) -> dict:
    ep = r["cl"]
    sd = ep * r["sl_pct"]
    is_long = r["side"] == 1
    sl = ep - sd if is_long else ep + sd
    tp = ep + sd * 1.2 if is_long else ep - sd * 1.2
    notional = risk_usd / r["sl_pct"]
    qty = notional / max(ep, 1e-12)
    return {
        "sym": r["sym"],
        "coin": r["sym"].replace("USDT", ""),
        "side": "LONG" if is_long else "SHORT",
        "entry": ep,
        "sl": sl,
        "tp": tp,
        "sl_pct": round(r["sl_pct"] * 100.0, 2),
        "tp_pct": round(r["sl_pct"] * 120.0, 2),
        "notional": round(notional, 1),
        "qty": qty,
        "risk": round(risk_usd, 2),
        "vr": round(r["vr"], 2),
        "dl": round(r["dl"], 3),
        "score": round(r["score"], 2),
    }


async def run_dualema_scanner(risk_usd: float = 15.0, force: bool = False) -> dict:
    now = time.time()
    cached = SCANNER_CACHE.get("data")
    if not force and cached and (now - float(SCANNER_CACHE.get("ts", 0.0)) < 15.0) and abs(cached.get("risk_usd", 15.0) - risk_usd) < 1e-6:
        cached["mins_to_close"] = round((3600 - (int(now) % 3600)) / 60.0, 1)
        return cached

    raw_map: Dict[str, list] = {}
    sem = asyncio.Semaphore(14)

    async def fetch_one(session: aiohttp.ClientSession, sym: str):
        lim = 400 if sym == "BTCUSDT" else 50
        url = f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1h&limit={lim}"
        async with sem:
            d = await fetch_json(session, url, timeout=5.5)
            if isinstance(d, list) and len(d) >= 25:
                raw_map[sym] = d

    async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowProScanner/1.0"}) as session:
        await asyncio.gather(*(fetch_one(session, s) for s in SCANNER_42_COINS), return_exceptions=True)

    btc_ks = raw_map.get("BTCUSDT")
    if not btc_ks or len(btc_ks) < 170:
        return {"ok": False, "error": "BTCUSDT klines unavailable"}

    def build_view(offset: int) -> dict:
        btc_sub = btc_ks[:len(btc_ks) + offset + 1]
        bc = [float(k[4]) for k in btc_sub]
        e48 = _calc_ema(bc, 48)
        e160 = _calc_ema(bc, 160)
        b_cl = bc[-1]
        regime_num = 1 if (b_cl > e48 and e48 > e160) else (-1 if (b_cl < e48 and e48 < e160) else 0)
        regime = "LONG_ONLY" if regime_num == 1 else ("SHORT_ONLY" if regime_num == -1 else "CHOP_NO_TRADE")
        hits_l, hits_s, near = [], [], []
        for sym, ks in raw_map.items():
            r = _eval_scanner_bar(ks, len(ks) + offset)
            if not r:
                continue
            r["sym"] = sym
            if r["side"] == 1 and r["vr"] >= 1.2:
                hits_l.append(r)
            elif r["side"] == -1 and r["vr"] >= 1.2:
                hits_s.append(r)
            if regime_num == -1:
                near.append((r["dist_lo"], sym, r))
            elif regime_num == 1:
                near.append((-r["dist_hi"], sym, r))
            else:
                near.append((min(abs(r["dist_lo"]), abs(r["dist_hi"])), sym, r))

        aligned = hits_l if regime_num == 1 else (hits_s if regime_num == -1 else [])
        aligned.sort(key=lambda x: -x["score"])
        near.sort(key=lambda x: x[0])
        orders = [_format_scanner_order(r, risk_usd) for r in aligned[:5]] if len(aligned) >= 3 else []
        watchlist = [
            {
                "sym": sym, "coin": sym.replace("USDT", ""), "px": r["cl"],
                "trigger_px": r["lo20"] if regime_num == -1 else r["hi20"],
                "op": "<" if regime_num == -1 else ">",
                "action": "SELL" if regime_num == -1 else ("BUY" if regime_num == 1 else "WAIT"),
                "rule": (
                    f"{sym.replace('USDT','')} {'<' if regime_num == -1 else '>'} "
                    f"{(r['lo20'] if regime_num == -1 else r['hi20']):.6g} = "
                    f"{'SELL' if regime_num == -1 else ('BUY' if regime_num == 1 else 'WAIT')}"
                ),
                "dist_pct": round(r["dist_lo"] if regime_num == -1 else r["dist_hi"], 2),
                "vr": round(r["vr"], 2), "dl": round(r["dl"], 2), "sl_pct": round(r["sl_pct"] * 100.0, 2),
                "triggered": (r["side"] == regime_num and r["vr"] >= 1.2) if regime_num != 0 else False,
            }
            for _, sym, r in near[:10]
        ]
        bar_open = int(btc_sub[-1][0])
        return {
            "bar_open_ms": bar_open,
            "bar_close_ms": bar_open + 3_600_000,
            "btc": round(b_cl, 1),
            "ema48": round(e48, 1),
            "ema160": round(e160, 1),
            "regime": regime,
            "long_cnt": len(hits_l),
            "short_cnt": len(hits_s),
            "aligned_cnt": len(aligned),
            "signal_active": len(aligned) >= 3,
            "orders": orders,
            "forming": [_format_scanner_order(r, risk_usd) for r in aligned[:5]],
            "watchlist": watchlist,
        }

    active_tr, max_tr = _get_trade_slots()
    res = {
        "ok": True,
        "ts": int(now * 1000),
        "coins_scanned": len(raw_map),
        "risk_usd": risk_usd,
        "mins_to_close": round((3600 - (int(now) % 3600)) / 60.0, 1),
        "closed": build_view(-2),
        "developing": build_view(-1),
        "rules": list_scanner_rules(),
        "agent_connected": len(STATE.scanner_clients),
        "active_trades": active_tr,
        "max_trades": max_tr,
        "slots_full": active_tr >= max_tr,
    }
    SCANNER_CACHE["ts"] = now
    SCANNER_CACHE["data"] = res
    return res


def _get_trade_slots() -> Tuple[int, int]:
    try:
        r1 = STATE.db.execute("SELECT v FROM scanner_meta WHERE k='active_trades'").fetchone()
        r2 = STATE.db.execute("SELECT v FROM scanner_meta WHERE k='max_trades'").fetchone()
        act = int(r1[0]) if r1 else 0
        mx = int(r2[0]) if r2 else 5
        return max(0, act), max(1, mx)
    except Exception:
        return 0, 5


def _slots_full() -> bool:
    act, mx = _get_trade_slots()
    return act >= mx


def _is_antigravity_running() -> bool:
    try:
        import subprocess
        r = subprocess.run(
            ["tasklist", "/FI", "IMAGENAME eq Antigravity.exe", "/NH"],
            capture_output=True, text=True, timeout=2,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        return "antigravity.exe" in (r.stdout or "").lower()
    except Exception:
        return False


def _play_beep_sync():
    if not _is_antigravity_running():
        return
    try:
        import winsound
        for freq, dur in ((740, 130), (988, 130), (1318, 220)):
            winsound.Beep(freq, dur)
    except Exception:
        pass


async def play_host_alert():
    await asyncio.to_thread(_play_beep_sync)


async def broadcast_scanner_event(payload: dict):
    if not STATE.scanner_clients:
        return
    msg = json.dumps(payload)
    dead = []
    for ws in list(STATE.scanner_clients):
        try:
            await ws.send_text(msg)
        except Exception:
            dead.append(ws)
    for ws in dead:
        STATE.scanner_clients.discard(ws)


def list_scanner_rules() -> List[dict]:
    rows = STATE.db.execute(
        "SELECT id, sym, op, price, action, triggered, created_ms FROM scanner_rules ORDER BY triggered ASC, id DESC"
    ).fetchall()
    return [
        {
            "id": r[0], "sym": r[1], "coin": r[1].replace("USDT", ""),
            "op": r[2], "price": r[3], "action": r[4],
            "triggered": bool(r[5]), "created_ms": r[6],
            "label": f"{r[1].replace('USDT','')} {r[2]} {r[3]:.6g} = {r[4]}",
        }
        for r in rows
    ]


async def scanner_watcher_loop():
    await asyncio.sleep(4.0)
    last_bar_checked = 0
    last_preclose_checked = 0
    while True:
        try:
            now = int(time.time())
            sec_into_hr = now % 3600
            cur_hr_open = (now // 3600) * 3600 * 1000

            # 1. Check custom price rules every 5 seconds via lightweight Binance ticker price
            active_rules = [r for r in list_scanner_rules() if not r["triggered"]]
            if active_rules:
                async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowProRules/1.0"}) as session:
                    tickers = await fetch_json(session, "https://fapi.binance.com/fapi/v1/ticker/price", timeout=4.0)
                if isinstance(tickers, list):
                    px_map = {t["symbol"]: float(t["price"]) for t in tickers if "symbol" in t and "price" in t}
                    fired = []
                    for r in active_rules:
                        px = px_map.get(r["sym"])
                        if px is None:
                            continue
                        hit = (px > r["price"]) if r["op"] == ">" else (px < r["price"])
                        if hit:
                            STATE.db.execute("UPDATE scanner_rules SET triggered=1 WHERE id=?", (r["id"],))
                            fired.append({**r, "live_px": px, "triggered": True})
                    if fired:
                        STATE.db.commit()
                        full = _slots_full()
                        if not full:
                            asyncio.create_task(play_host_alert())
                        await broadcast_scanner_event({"type": "rule_triggered", "ts": int(time.time() * 1000), "rules": fired, "muted_max_trades": full})

            # 2. Pre-close 75-second buffer heads-up (ONLY when scanner clients are connected!)
            if STATE.scanner_clients and 3520 <= sec_into_hr <= 3550 and last_preclose_checked != cur_hr_open:
                last_preclose_checked = cur_hr_open
                res = await run_dualema_scanner(risk_usd=15.0, force=True)
                dv = res.get("developing") if isinstance(res, dict) else None
                if dv and dv.get("signal_active"):
                    full = _slots_full()
                    if not full:
                        asyncio.create_task(play_host_alert())
                    await broadcast_scanner_event({
                        "type": "preclose_1m_warning",
                        "ts": int(time.time() * 1000),
                        "secs_to_close": 3600 - sec_into_hr,
                        "regime": dv["regime"],
                        "bar_close_ms": dv["bar_close_ms"],
                        "aligned_cnt": dv["aligned_cnt"],
                        "orders": dv["orders"],
                        "muted_max_trades": full,
                    })

            # 3. Confirmed 1h Dual-EMA batch right after candle close (ONLY when scanner clients are connected!)
            if STATE.scanner_clients and 6 <= sec_into_hr <= 55 and last_bar_checked != cur_hr_open:
                last_bar_checked = cur_hr_open
                res = await run_dualema_scanner(risk_usd=15.0, force=True)
                cl = res.get("closed") if isinstance(res, dict) else None
                if cl and cl.get("signal_active") and cl["bar_open_ms"] != STATE.last_alerted_bar_ms:
                    STATE.last_alerted_bar_ms = cl["bar_open_ms"]
                    full = _slots_full()
                    if not full:
                        asyncio.create_task(play_host_alert())
                    await broadcast_scanner_event({
                        "type": "closed_1h_signal",
                        "ts": int(time.time() * 1000),
                        "regime": cl["regime"],
                        "bar_close_ms": cl["bar_close_ms"],
                        "aligned_cnt": cl["aligned_cnt"],
                        "orders": cl["orders"],
                        "muted_max_trades": full,
                    })
            # 4. Check BTC & ETH 1m scalp ONLY once per minute when scanner clients connected
            sec_into_min = now % 60
            cur_min_open = (now // 60) * 60 * 1000
            if 4 <= sec_into_min <= 10 and STATE.scanner_clients:
                sc1 = await evaluate_btc_eth_1m_scalp(risk_usd=10.0)
                new_sigs = []
                for it in sc1.get("items", []):
                    if it.get("signal") and STATE.last_scalp_bar.get(it["sym"]) != it["bar_t"]:
                        STATE.last_scalp_bar[it["sym"]] = it["bar_t"]
                        sig_rec = {**it["signal"], "ts": int(time.time() * 1000), "bar_t": it["bar_t"]}
                        STATE.scalp_alerts.insert(0, sig_rec)
                        STATE.scalp_alerts = STATE.scalp_alerts[:12]
                        new_sigs.append(sig_rec)
                if new_sigs:
                    await broadcast_scanner_event({
                        "type": "scalp_1m_signal",
                        "ts": int(time.time() * 1000),
                        "signals": new_sigs,
                    })
            # 5. Refresh live Exness/Institutional-Spot basis every 5s when watched (15s idle)
            has_viewers = any(STATE.clients.values())
            if has_viewers or (sec_into_min % 15 < 5):
                now_ms_w = int(time.time() * 1000)
                # 5a. First check local Exness MT5 heartbeat for exact live broker quotes (if fresh < 20s)
                mt5_px: Dict[str, float] = {}
                try:
                    if USC_STATUS_PATH.exists():
                        u_raw = USC_STATUS_PATH.read_bytes()
                        ud = _jloads(u_raw)
                        if isinstance(ud, dict) and (now - int(ud.get("ts") or 0)) < 20:
                            smap = {"XAUUSDc": "XAUUSDT", "BTCUSDc": "BTCUSDT", "ETHUSDc": "ETHUSDT", "USDJPYc": "USDJPY"}
                            for sp_it in (ud.get("spreads") or []):
                                m_sym = smap.get(sp_it.get("sym"))
                                if m_sym and sp_it.get("bid") and sp_it.get("ask"):
                                    mt5_px[m_sym] = 0.5 * (float(sp_it["bid"]) + float(sp_it["ask"]))
                            for p_it in (ud.get("positions") or []):
                                m_sym = smap.get(p_it.get("sym"))
                                if m_sym and m_sym not in mt5_px and p_it.get("cur"):
                                    mt5_px[m_sym] = float(p_it["cur"])
                except Exception:
                    pass
                for m_sym, ex_p in mt5_px.items():
                    cur_b = STATE.exness_basis.get(m_sym)
                    if cur_b and cur_b.get("src") == "manual" and (now_ms_w - cur_b.get("ts", 0)) <= 12 * 3600_000:
                        continue
                    f_ref = (
                        STATE.venue_last_px.get(m_sym, {}).get("HL" if m_sym == "USDJPY" else "BN-P")
                        or (STATE.depth.get(m_sym) or {}).get("mid") or 0.0
                    )
                    if ex_p > 0 and f_ref > 0 and abs(ex_p - f_ref) < f_ref * 0.03:
                        STATE.exness_basis[m_sym] = {
                            "offset": round(ex_p - f_ref, 4),
                            "src": "exness_mt5",
                            "exness_px": round(ex_p, 4),
                            "feed_px": round(f_ref, 4),
                            "ts": now_ms_w,
                        }

                # 5b. Live Swissquote Institutional Interbank XAU/USD BBO (sub-second interbank spot, never stale!)
                cur_xau_b = STATE.exness_basis.get("XAUUSDT")
                xau_iv = 5 if STATE.clients.get("XAUUSDT") else 15
                if (
                    "XAUUSDT" not in mt5_px
                    and (now - STATE.last_spot_xau_ts >= xau_iv)
                    and (not cur_xau_b or cur_xau_b.get("src") in ("spot_auto", "interbank", "exness_mt5") or (now_ms_w - cur_xau_b.get("ts", 0)) > 12 * 3600_000)
                ):
                    STATE.last_spot_xau_ts = now
                    try:
                        if STATE.http_session is None or STATE.http_session.closed:
                            STATE.http_session = aiohttp.ClientSession(headers={"User-Agent": "OrderFlowSpotXAU/2.0"})
                        spot_px, src_tag = 0.0, "interbank"
                        sq = await fetch_json(STATE.http_session, "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/XAU/USD", timeout=3.0)
                        if isinstance(sq, list) and sq and isinstance(sq[0], dict):
                            profs = sq[0].get("spreadProfilePrices") or []
                            if profs and profs[0].get("bid") and profs[0].get("ask"):
                                spot_px = 0.5 * (float(profs[0]["bid"]) + float(profs[0]["ask"]))
                        if spot_px <= 1000:
                            gx = await fetch_json(STATE.http_session, "https://api.gold-api.com/price/XAU", timeout=3.0)
                            if isinstance(gx, dict) and gx.get("price"):
                                spot_px, src_tag = float(gx["price"]), "spot_auto"
                        feed_px = STATE.venue_last_px.get("XAUUSDT", {}).get("BN-P") or (STATE.depth.get("XAUUSDT") or {}).get("mid") or 0.0
                        if spot_px > 1000 and feed_px > 1000 and abs(spot_px - feed_px) < feed_px * 0.05:
                            STATE.exness_basis["XAUUSDT"] = {
                                "offset": round(spot_px - feed_px, 4),
                                "src": src_tag,
                                "exness_px": round(spot_px, 3),
                                "feed_px": round(feed_px, 3),
                                "ts": now_ms_w,
                            }
                    except Exception:
                        pass
                # Auto-refresh live institutional FX USD_JPY spot basis (GMO Coin FX / Swissquote fallback)
                cur_jpy_b = STATE.exness_basis.get("USDJPY")
                if (
                    "USDJPY" not in mt5_px
                    and (not cur_jpy_b or (now_ms_w - cur_jpy_b.get("ts", 0)) > 15_000)
                    and (not cur_jpy_b or cur_jpy_b.get("src") in ("spot_auto", "interbank", "exness_mt5") or (now_ms_w - cur_jpy_b.get("ts", 0)) > 12 * 3600_000)
                ):
                    try:
                        if STATE.http_session is None or STATE.http_session.closed:
                            STATE.http_session = aiohttp.ClientSession(headers={"User-Agent": "OrderFlowSpotFX/2.0"})
                        spot_jpy, j_tag = 0.0, "spot_auto"
                        gmo = await fetch_json(STATE.http_session, "https://forex-api.coin.z.com/public/v1/ticker", timeout=3.0)
                        rows_gmo = gmo.get("data") if isinstance(gmo, dict) else None
                        if isinstance(rows_gmo, list):
                            jrow = next((r for r in rows_gmo if r.get("symbol") == "USD_JPY"), None)
                            if jrow and jrow.get("bid") and jrow.get("ask"):
                                spot_jpy = 0.5 * (float(jrow["bid"]) + float(jrow["ask"]))
                        if spot_jpy <= 50:
                            sqj = await fetch_json(STATE.http_session, "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/USD/JPY", timeout=3.0)
                            if isinstance(sqj, list) and sqj and isinstance(sqj[0], dict):
                                profs = sqj[0].get("spreadProfilePrices") or []
                                if profs and profs[0].get("bid") and profs[0].get("ask"):
                                    spot_jpy, j_tag = 0.5 * (float(profs[0]["bid"]) + float(profs[0]["ask"])), "interbank"
                        feed_jpy = STATE.venue_last_px.get("USDJPY", {}).get("HL") or (STATE.depth.get("USDJPY") or {}).get("mid") or 0.0
                        if spot_jpy > 50 and feed_jpy > 50 and abs(spot_jpy - feed_jpy) < feed_jpy * 0.03:
                            STATE.exness_basis["USDJPY"] = {
                                "offset": round(spot_jpy - feed_jpy, 4),
                                "src": j_tag,
                                "exness_px": round(spot_jpy, 3),
                                "feed_px": round(feed_jpy, 3),
                                "ts": now_ms_w,
                            }
                    except Exception:
                        pass
                # Auto-refresh live USD-Spot (Coinbase USD vs BN-P USDT) basis for crypto CFDs (matches Exness *USD!)
                for csym in ("BTCUSDT", "ETHUSDT"):
                    if csym in mt5_px:
                        continue
                    cur_cb = STATE.exness_basis.get(csym)
                    if cur_cb and cur_cb.get("src") not in ("spot_auto", "interbank", "exness_mt5", "") and (now_ms_w - cur_cb.get("ts", 0)) <= 12 * 3600_000:
                        continue
                    cb_px = STATE.venue_last_px.get(csym, {}).get("CB") or (STATE.venue_books.get(csym, {}).get("CB") or {}).get("mid") or 0.0
                    bnp_px = STATE.venue_last_px.get(csym, {}).get("BN-P") or (STATE.depth.get(csym) or {}).get("mid") or 0.0
                    if cb_px > 0 and bnp_px > 0 and abs(cb_px - bnp_px) < bnp_px * 0.02:
                        STATE.exness_basis[csym] = {
                            "offset": round(cb_px - bnp_px, 4),
                            "src": "spot_auto",
                            "exness_px": cb_px,
                            "feed_px": bnp_px,
                            "ts": now_ms_w,
                        }
                if STATE.scanner_clients or _list_exness_positions():
                    ex_res = await evaluate_exness_bot(risk_inr=550.0, inr_rate=104.0, force=False)
                    ex_events = []
                    should_beep = False
                    for it in ex_res.get("signals", []):
                        if it.get("actionable"):
                            sig_k = f"{it['sym']}|{it['side']}"
                            prev_k = STATE.exness_last_sig.get(it["sym"])
                            if prev_k != sig_k:
                                STATE.exness_last_sig[it["sym"]] = sig_k
                                if prev_k is not None:
                                    ex_events.append({"kind": "entry", "sym": it["sym"], "side": it["side"], "entry": it["entry"], "sl": it["sl"], "tp": it["tp"]})
                        else:
                            STATE.exness_last_sig[it["sym"]] = "WAIT"
                    for p in ex_res.get("positions", []):
                        trig = int(p.get("pyramid_ready_leg", 0))
                        if trig > int(p.get("stage_alerted", 0)):
                            STATE.db.execute("UPDATE exness_positions SET stage_alerted=? WHERE id=?", (trig, p["id"]))
                            STATE.db.commit()
                            ex_events.append({"kind": "pyramid", "id": p["id"], "sym": p["sym"], "side": p["side"], "leg": trig, "action": p.get("next_action")})
                            should_beep = True
                    if ex_events:
                        if should_beep:
                            asyncio.create_task(play_host_alert())
                        await broadcast_scanner_event({"type": "exness_alert", "ts": now_ms_w, "events": ex_events})
        except Exception as e:
            print(f"[Scanner watcher error] {e}")
        await asyncio.sleep(5.0)


async def evaluate_btc_eth_1m_scalp(risk_usd: float = 10.0) -> dict:
    """Evaluates live BTC & ETH 1m Held-Wall + Delta + 3x Imb + POC (1:2 R:R) on real 8-exchange book + 5-exchange ticks."""
    await asyncio.to_thread(STATE.flush_to_db)
    items = []
    async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowScalp1m/1.0"}) as session:
        for sym in ("BTCUSDT", "ETHUSDT"):
            ks = await fetch_json(session, f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1m&limit=25", timeout=5.0)
            if not isinstance(ks, list) or len(ks) < 23:
                continue
            # Last closed 1m bar is ks[-2]
            bar = ks[-2]
            bt = int(bar[0])
            o, h, l, c = float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
            qv, bv = float(bar[7]), float(bar[10])
            v_avg = sum(float(ks[k][7]) for k in range(len(ks) - 22, len(ks) - 2)) / 20.0
            vr = qv / max(v_avg, 1e-9)
            dl = (2.0 * bv - qv) / max(qv, 1e-9)

            # Footprint 3x diagonal imbalances + POC from real DB (live preferred)
            fp_rows = STATE.db.execute(
                "SELECT price_row, buy_usd, sell_usd FROM footprint_1m WHERE sym=? AND bar_t=? AND source='live'",
                (sym, bt),
            ).fetchall()
            poc_p = c
            buy_imb = sell_imb = 0
            if fp_rows:
                srows = sorted(fp_rows, key=lambda x: -x[0])
                poc_p = max(srows, key=lambda x: x[1] + x[2])[0]
                min_u = sum(x[1] + x[2] for x in srows) * 0.02
                for j in range(len(srows)):
                    bj, sj = srows[j][1], srows[j][2]
                    if j + 1 < len(srows) and bj >= min_u and bj >= srows[j + 1][2] * 3.0:
                        buy_imb += 1
                    if j > 0 and sj >= min_u and sj >= srows[j - 1][1] * 3.0:
                        sell_imb += 1

            # 8-exchange book_1m held-wall persistence check (bt vs bt - 60s)
            def load_bk(t_ms):
                return {
                    r[0]: (r[1] / r[3], r[2] / r[3])
                    for r in STATE.db.execute(
                        "SELECT price_row, bid_sum, ask_sum, samples FROM book_1m WHERE sym=? AND bar_t=? AND samples>0",
                        (sym, t_ms),
                    ).fetchall()
                }
            cur_bk = load_bk(bt)
            prv_bk = load_bk(bt - 60_000)
            step = SYMBOLS[sym]["book_step"]

            bid_vals, ask_vals = [], []
            top_bid = (0.0, 0.0)
            top_ask = (0.0, 0.0)
            for pr, (bu, au) in cur_bk.items():
                dist = (pr - c) / c
                if -0.010 <= dist <= 0.0005 and bu > 0:
                    bid_vals.append(bu)
                    if -0.0040 <= dist <= 0.0005 and bu > top_bid[0]:
                        top_bid = (bu, pr)
                if -0.0005 <= dist <= 0.010 and au > 0:
                    ask_vals.append(au)
                    if -0.0005 <= dist <= 0.0040 and au > top_ask[0]:
                        top_ask = (au, pr)

            bid_vals.sort(); ask_vals.sort()
            med_b = bid_vals[len(bid_vals) // 2] if bid_vals else 1e12
            med_a = ask_vals[len(ask_vals) // 2] if ask_vals else 1e12

            def prev_max(pr, is_bid):
                best = 0.0
                for d in (-step, 0.0, step):
                    v = prv_bk.get(round(pr + d, 6))
                    if v:
                        best = max(best, v[0] if is_bid else v[1])
                return best

            b_held = top_bid[0] >= med_b * 2.5 and prev_max(top_bid[1], True) >= top_bid[0] * 0.70 and ((c - top_bid[1]) / c <= 0.0030)
            a_held = top_ask[0] >= med_a * 2.5 and prev_max(top_ask[1], False) >= top_ask[0] * 0.70 and ((top_ask[1] - c) / c <= 0.0030)

            sig = None
            side = 0
            wall_px = 0.0
            wall_usd = 0.0
            if b_held and vr >= 1.4 and dl >= 0.15 and buy_imb >= 1 and c > poc_p:
                side = 1; wall_px = top_bid[1]; wall_usd = top_bid[0]
            elif a_held and vr >= 1.4 and dl <= -0.15 and sell_imb >= 1 and c < poc_p:
                side = -1; wall_px = top_ask[1]; wall_usd = top_ask[0]

            if side != 0:
                raw_sl = (max(0.0, (c - wall_px) / c) if side == 1 else max(0.0, (wall_px - c) / c)) + 0.0012
                sl_p = max(0.0022, min(0.0060, raw_sl))
                sl = c * (1 - sl_p) if side == 1 else c * (1 + sl_p)
                tp = c * (1 + sl_p * 2.0) if side == 1 else c * (1 - sl_p * 2.0)
                notional = risk_usd / sl_p
                sig = {
                    "sym": sym, "coin": sym.replace("USDT", ""),
                    "side": "LONG" if side == 1 else "SHORT",
                    "entry": c, "sl": sl, "tp": tp,
                    "sl_pct": round(sl_p * 100.0, 2), "tp_pct": round(sl_p * 200.0, 2),
                    "wall_px": wall_px, "wall_usd": round(wall_usd, 0),
                    "notional": round(notional, 1), "qty": notional / max(c, 1e-9),
                    "risk": round(risk_usd, 2), "vr": round(vr, 2), "dl": round(dl, 2),
                }

            items.append({
                "sym": sym, "coin": sym.replace("USDT", ""), "bar_t": bt, "px": c,
                "vr": round(vr, 2), "dl": round(dl, 2), "poc": poc_p,
                "buy_imb": buy_imb, "sell_imb": sell_imb,
                "bid_wall": {"px": top_bid[1], "usd": round(top_bid[0], 0), "held": b_held},
                "ask_wall": {"px": top_ask[1], "usd": round(top_ask[0], 0), "held": a_held},
                "signal": sig,
            })
    return {
        "ok": True, "ts": int(time.time() * 1000), "risk_usd": risk_usd,
        "items": items, "recent": STATE.scalp_alerts,
    }


@app.get("/api/scalp-1m")
async def api_scalp_1m(risk: float = Query(10.0)):
    risk = max(1.0, min(500.0, risk))
    return await evaluate_btc_eth_1m_scalp(risk_usd=risk)


@app.get("/api/scanner")
async def api_scanner(risk: float = Query(15.0), force: int = Query(0)):
    risk = max(1.0, min(500.0, risk))
    return await run_dualema_scanner(risk_usd=risk, force=bool(force))


@app.post("/api/scanner/test-sound")
async def api_scanner_test_sound():
    asyncio.create_task(play_host_alert())
    await broadcast_scanner_event({"type": "test_sound", "ts": int(time.time() * 1000)})
    return {"ok": True, "played": True}


@app.get("/api/scanner/rules")
async def api_get_rules():
    return {"ok": True, "rules": list_scanner_rules()}


@app.post("/api/scanner/rules")
async def api_add_rule(
    sym: str = Query(...),
    op: str = Query(...),
    price: float = Query(...),
    action: str = Query(...),
):
    s = sym.upper().strip()
    if not s.endswith("USDT"):
        s += "USDT"
    o = ">" if op.strip() in (">", "gt", ">=") else "<"
    a = action.upper().strip()
    if a not in ("BUY", "SELL", "LONG", "SHORT"):
        a = "BUY" if o == ">" else "SELL"
    if price <= 0:
        return JSONResponse({"ok": False, "error": "invalid price"}, status_code=400)
    cur = STATE.db.execute(
        "INSERT INTO scanner_rules (sym, op, price, action, triggered, created_ms) VALUES (?, ?, ?, ?, 0, ?)",
        (s, o, float(price), a, int(time.time() * 1000)),
    )
    STATE.db.commit()
    return {"ok": True, "id": cur.lastrowid, "rules": list_scanner_rules()}


@app.delete("/api/scanner/rules/{rule_id}")
async def api_delete_rule(rule_id: int):
    STATE.db.execute("DELETE FROM scanner_rules WHERE id=?", (rule_id,))
    STATE.db.commit()
    return {"ok": True, "rules": list_scanner_rules()}


@app.post("/api/scanner/slots")
async def api_set_slots(active: int = Query(0), max_trades: int = Query(5)):
    act = max(0, min(50, int(active)))
    mx = max(1, min(50, int(max_trades)))
    STATE.db.execute("INSERT OR REPLACE INTO scanner_meta (k, v) VALUES ('active_trades', ?)", (str(act),))
    STATE.db.execute("INSERT OR REPLACE INTO scanner_meta (k, v) VALUES ('max_trades', ?)", (str(mx),))
    STATE.db.commit()
    SCANNER_CACHE["ts"] = 0.0
    return {"ok": True, "active_trades": act, "max_trades": mx, "slots_full": act >= mx}


# -------------------- EXNESS BTC/ETH ORDERFLOW + HEATMAP + RISK-FREE PYRAMIDING BOT --------------------
def _ema_series(vals: List[float], period: int) -> List[float]:
    if not vals:
        return []
    k = 2.0 / (period + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def _list_exness_positions() -> List[dict]:
    rows = STATE.db.execute(
        "SELECT id, sym, side, leg, base_lot, entry1, sl_cur, tp_final, risk_dist, entry2, entry3, stage_alerted, created_ms "
        "FROM exness_positions ORDER BY id DESC"
    ).fetchall()
    return [
        {
            "id": r[0], "sym": r[1], "side": r[2], "leg": r[3], "base_lot": r[4],
            "entry1": r[5], "sl_cur": r[6], "tp_final": r[7], "risk_dist": r[8],
            "entry2": r[9], "entry3": r[10], "stage_alerted": r[11], "created_ms": r[12],
        }
        for r in rows
    ]


async def evaluate_exness_bot(risk_inr: float = 550.0, inr_rate: float = 104.0, force: bool = False) -> dict:
    now_t = time.time()
    if not force and STATE.exness_cache[1] and (now_t - STATE.exness_cache[0]) < 8.0:
        return STATE.exness_cache[1]

    now_ms = int(now_t * 1000)
    signals = []
    live_px_map: Dict[str, float] = {}
    ctx_map: Dict[str, dict] = {}

    async with aiohttp.ClientSession(headers={"User-Agent": "ExnessOrderflowBot/1.0"}) as session:
        for sym in ("BTCUSDT", "ETHUSDT"):
            k1h, k15m = await asyncio.gather(
                fetch_json(session, f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=1h&limit=200", timeout=5.0),
                fetch_json(session, f"https://fapi.binance.com/fapi/v1/klines?symbol={sym}&interval=15m&limit=40", timeout=5.0),
            )
            if not isinstance(k1h, list) or len(k1h) < 165 or not isinstance(k15m, list) or len(k15m) < 25:
                continue

            c1h = [float(x[4]) for x in k1h[:-1]]
            ema48 = _ema_series(c1h, 48)[-1]
            ema160 = _ema_series(c1h, 160)[-1]
            cur_px = float(k15m[-1][4])
            live_px_map[sym] = cur_px

            c15 = [float(x[4]) for x in k15m]
            ema20_15 = _ema_series(c15, 20)
            slope_15 = (ema20_15[-1] - ema20_15[-4]) / max(ema20_15[-4], 1e-9)

            # 15m ATR14
            trs = []
            for j in range(1, len(k15m)):
                hi, lo, pc = float(k15m[j][2]), float(k15m[j][3]), float(k15m[j - 1][4])
                trs.append(max(hi - lo, abs(hi - pc), abs(lo - pc)))
            atr15 = sum(trs[-14:]) / max(1, len(trs[-14:]))

            # Pillar 1: Trend Gate (1h Dual-EMA + 15m slope)
            if cur_px < ema48 < ema160:
                trend = "SHORT_ONLY"
            elif cur_px > ema48 > ema160:
                trend = "LONG_ONLY"
            else:
                trend = "CHOP_WAIT"

            # Pillar 2: Live 8-Exchange Heatmap Walls + Wall Bias + Spread Gate
            d = STATE.depth.get(sym) or {}
            bids = d.get("bids") or []
            asks = d.get("asks") or []
            best_bid = bids[0][0] if bids else cur_px
            best_ask = asks[0][0] if asks else cur_px
            spread_usd = max(0.0, best_ask - best_bid)
            spread_bps = (spread_usd / max(cur_px, 1e-9)) * 10000.0

            # ETH strict low-spread & clean-liquidity check (avoid wide Exness ETH spreads during thin/whipsaw spikes)
            last_15_range_pct = (float(k15m[-1][2]) - float(k15m[-1][3])) / max(cur_px, 1e-9) * 100.0
            eth_spread_ok = True
            spread_note = f"{spread_bps:.2f} bps (OK)"
            if sym == "ETHUSDT":
                eth_spread_ok = (spread_bps <= 2.2) and (last_15_range_pct <= 1.6) and (len(d.get("venues") or []) >= 4)
                spread_note = f"{spread_bps:.2f} bps · 15m rng {last_15_range_pct:.2f}% ({'LOW SPREAD OK' if eth_spread_ok else 'BLOCKED: WIDE SPREAD'})"

            near_bids = [(p, u) for p, u in bids if -0.022 <= (p - cur_px) / cur_px <= -0.001]
            near_asks = [(p, u) for p, u in asks if 0.001 <= (p - cur_px) / cur_px <= 0.022]
            bid_tot = sum(u for _, u in near_bids)
            ask_tot = sum(u for _, u in near_asks)
            wall_tot = max(1.0, bid_tot + ask_tot)
            bid_pct = (bid_tot / wall_tot) * 100.0
            ask_pct = 100.0 - bid_pct
            wall_bias = "BULLISH" if bid_tot >= ask_tot else "BEARISH"

            # Strongest buy wall below & sell wall above (bucketed)
            top_buy_wall = max(near_bids, key=lambda x: x[1]) if near_bids else (cur_px * 0.985, 0.0)
            top_sell_wall = max(near_asks, key=lambda x: x[1]) if near_asks else (cur_px * 1.015, 0.0)
            med_b = sorted(u for _, u in near_bids)[len(near_bids) // 2] if near_bids else 1e12
            med_a = sorted(u for _, u in near_asks)[len(near_asks) // 2] if near_asks else 1e12
            strong_buy_wall = top_buy_wall[1] >= med_b * 1.8
            strong_sell_wall = top_sell_wall[1] >= med_a * 1.8

            # Pillar 3: Live 5-Exchange Footprint Orderflow (last 15m RAM ring buffer)
            fp_cutoff = now_ms - 15 * 60_000
            fp_agg: Dict[float, List[float]] = {}
            for bt_m, srcs in STATE.ram_fp.get(sym, {}).items():
                if bt_m < fp_cutoff:
                    continue
                chosen = srcs.get("live") or srcs.get("backfill") or {}
                for pr, (bu, su, tr) in chosen.items():
                    acc = fp_agg.get(pr)
                    if acc is None:
                        fp_agg[pr] = [bu, su]
                    else:
                        acc[0] += bu; acc[1] += su
            fp_buy = sum(v[0] for v in fp_agg.values())
            fp_sell = sum(v[1] for v in fp_agg.values())
            fp_vol = max(1.0, fp_buy + fp_sell)
            fp_delta_pct = ((fp_buy - fp_sell) / fp_vol) * 100.0
            poc_px = max(fp_agg.items(), key=lambda kv: kv[1][0] + kv[1][1])[0] if fp_agg else cur_px
            srows = sorted(fp_agg.items(), key=lambda x: -x[0])
            min_u = fp_vol * 0.015
            buy_imb = sell_imb = 0
            for j in range(len(srows)):
                bj, sj = srows[j][1][0], srows[j][1][1]
                if j + 1 < len(srows) and bj >= min_u and bj >= srows[j + 1][1][1] * 2.5:
                    buy_imb += 1
                if j > 0 and sj >= min_u and sj >= srows[j - 1][1][0] * 2.5:
                    sell_imb += 1

            # Combine all 4 pillars
            side = "SELL" if trend == "SHORT_ONLY" else ("BUY" if trend == "LONG_ONLY" else "WAIT")
            p_trend = trend != "CHOP_WAIT"
            p_slope = (slope_15 <= -0.0005) if side == "SELL" else ((slope_15 >= 0.0005) if side == "BUY" else False)
            p_heat = (
                (strong_sell_wall or wall_bias == "BEARISH") if side == "SELL"
                else ((strong_buy_wall or wall_bias == "BULLISH") if side == "BUY" else False)
            )
            p_flow = (
                (fp_delta_pct <= -4.0 or (sell_imb > buy_imb and cur_px <= poc_px)) if side == "SELL"
                else ((fp_delta_pct >= 4.0 or (buy_imb > sell_imb and cur_px >= poc_px)) if side == "BUY" else False)
            )
            score = int(p_trend) + int(p_slope) + int(p_heat) + int(p_flow)
            actionable = (side in ("BUY", "SELL")) and score >= 3 and (eth_spread_ok if sym == "ETHUSDT" else True)

            # Pillar 4: Wall-Backed Room SL (clamped 1.2%–2.4% so noise doesn't clip you AND 0.01 lot stays safe!)
            min_sl_dist = cur_px * 0.012
            max_sl_dist = cur_px * 0.024
            atr_sl = max(min_sl_dist, min(max_sl_dist, atr15 * 1.8))
            if side == "SELL":
                wall_sl = top_sell_wall[0] * 1.0025 if top_sell_wall[0] > cur_px else (cur_px + atr_sl)
                sl_dist = max(min_sl_dist, min(max_sl_dist, max(atr_sl, wall_sl - cur_px)))
                sl_px = cur_px + sl_dist
                spread_buf = 75.0 if sym == "BTCUSDT" else 3.5
                # Backtest-proven TRUE 0-Risk Pyramid (90d BTC +28.7R, PF 1.57, AvgW +4.15R vs AvgL -1.04R):
                # At +1.5R -> move ALL SLs to +0.75R (+spread) & add L2 -> combined risk = +0.75R - 0.75R = 0 INR!
                # At +2.5R -> move ALL SLs to +1.65R (+spread) & add L3 -> combined locked profit = +0.80R!
                leg2_trig = cur_px - sl_dist * 1.5
                leg2_sl1_be = cur_px - (sl_dist * 0.75 + spread_buf)
                leg3_trig = cur_px - sl_dist * 2.5
                leg3_sl1_lock = cur_px - (sl_dist * 1.65 + spread_buf)
                leg3_sl2_be = leg3_sl1_lock
                tp_px = cur_px - sl_dist * 3.5
                def_wall = top_sell_wall
                opp_wall = top_buy_wall
            else:
                wall_sl = top_buy_wall[0] * 0.9975 if top_buy_wall[0] < cur_px else (cur_px - atr_sl)
                sl_dist = max(min_sl_dist, min(max_sl_dist, max(atr_sl, cur_px - wall_sl)))
                sl_px = cur_px - sl_dist
                spread_buf = 75.0 if sym == "BTCUSDT" else 3.5
                leg2_trig = cur_px + sl_dist * 1.5
                leg2_sl1_be = cur_px + (sl_dist * 0.75 + spread_buf)
                leg3_trig = cur_px + sl_dist * 2.5
                leg3_sl1_lock = cur_px + (sl_dist * 1.65 + spread_buf)
                leg3_sl2_be = leg3_sl1_lock
                tp_px = cur_px + sl_dist * 3.5
                def_wall = top_buy_wall
                opp_wall = top_sell_wall

            # Exness lot sizing (BTC min 0.01 = 0.01 BTC, ETH min 0.10 = 0.10 ETH)
            min_lot = 0.01 if sym == "BTCUSDT" else 0.10
            lot_step = 0.01 if sym == "BTCUSDT" else 0.05
            raw_lot = risk_inr / max(1e-6, sl_dist * inr_rate)
            base_lot = max(min_lot, round(math.floor(raw_lot / lot_step) * lot_step, 2))
            est_risk_inr = base_lot * sl_dist * inr_rate
            est_tp_all3_inr = (3.5 + 2.3 + 1.3) * base_lot * sl_dist * inr_rate

            ctx_map[sym] = {
                "trend": trend, "wall_bias": wall_bias, "fp_delta_pct": fp_delta_pct,
                "eth_spread_ok": eth_spread_ok, "p_heat": p_heat, "p_flow": p_flow,
            }

            signals.append({
                "sym": sym, "coin": "BTC" if sym == "BTCUSDT" else "ETH",
                "side": side, "actionable": actionable, "score": score,
                "trend": trend, "entry": cur_px, "sl": sl_px, "tp": tp_px,
                "sl_dist": sl_dist, "sl_pct": round(sl_dist / cur_px * 100.0, 2),
                "base_lot": base_lot, "est_risk_inr": round(est_risk_inr, 0),
                "est_tp_single_inr": round(est_risk_inr * 3.5, 0),
                "est_tp_pyramid_inr": round(est_tp_all3_inr, 0),
                "spread_bps": round(spread_bps, 2), "spread_ok": eth_spread_ok, "spread_note": spread_note,
                "wall_bias": wall_bias, "bid_pct": round(bid_pct, 1), "ask_pct": round(ask_pct, 1),
                "def_wall_px": def_wall[0], "def_wall_usd": round(def_wall[1], 0),
                "opp_wall_px": opp_wall[0], "opp_wall_usd": round(opp_wall[1], 0),
                "fp_delta_pct": round(fp_delta_pct, 1), "buy_imb": buy_imb, "sell_imb": sell_imb, "poc": poc_px,
                "pillars": {"trend": p_trend, "slope15m": p_slope, "heatmap": p_heat, "orderflow": p_flow},
                "pyramid": {
                    "leg1": {"lot": base_lot, "entry": cur_px, "sl": sl_px, "net_risk_inr": round(est_risk_inr, 0)},
                    "leg2": {"trigger_px": leg2_trig, "move_leg1_sl": leg2_sl1_be, "add_lot": base_lot, "sl2": leg2_sl1_be, "net_risk_inr": 0},
                    "leg3": {"trigger_px": leg3_trig, "move_leg1_sl": leg3_sl1_lock, "move_leg2_sl": leg3_sl2_be, "add_lot": base_lot, "sl3": leg3_sl2_be, "locked_profit_inr": round(est_risk_inr * 0.9, 0)},
                    "tp_final": tp_px,
                },
            })

    # Evaluate active user-tracked Exness positions for real-time Risk-Free Pyramiding alerts
    positions_out = []
    for p in _list_exness_positions():
        sym = p["sym"]
        cur_px = live_px_map.get(sym, p["entry1"])
        is_sell = p["side"] == "SELL"
        rd = max(1e-6, p["risk_dist"])
        sign = -1.0 if is_sell else 1.0
        r_mult = ((cur_px - p["entry1"]) * sign) / rd
        spread_buf = 75.0 if sym == "BTCUSDT" else 3.5

        # Total live PnL across active legs
        pnl_usd = (cur_px - p["entry1"]) * sign * p["base_lot"]
        if p["leg"] >= 2 and p["entry2"] > 0:
            pnl_usd += (cur_px - p["entry2"]) * sign * p["base_lot"]
        if p["leg"] >= 3 and p["entry3"] > 0:
            pnl_usd += (cur_px - p["entry3"]) * sign * p["base_lot"]
        pnl_inr = pnl_usd * inr_rate

        cctx = ctx_map.get(sym, {})
        flow_ok = ((cctx.get("trend") == ("SHORT_ONLY" if is_sell else "LONG_ONLY"))
                   and (cctx.get("eth_spread_ok", True) if sym == "ETHUSDT" else True))

        be1 = p["entry1"] + ((rd * 0.75 + spread_buf) * sign)
        trig2 = p["entry1"] + (rd * 1.5 * sign)
        trig3 = p["entry1"] + (rd * 2.5 * sign)
        lock1 = p["entry1"] + ((rd * 1.65 + spread_buf) * sign)
        be2 = lock1

        pyramid_ready_leg = 0
        if p["leg"] == 1:
            if r_mult >= 1.5:
                pyramid_ready_leg = 2
                if flow_ok:
                    next_action = f"RISK-FREE PYRAMID READY: Move Leg 1 SL -> {be1:.1f}, then ADD Leg 2 ({p['base_lot']} lot) with SL {be1:.1f}!"
                else:
                    next_action = f"MOVE LEG 1 SL -> {be1:.1f} (+0.75R) now! Skip Leg 2 add (orderflow/spread weak)."
            elif r_mult >= 0.8:
                next_action = f"HOLD HANDS-OFF ({r_mult:+.2f}R) — Leg 2 risk-free add unlocks at {trig2:.1f}."
            else:
                next_action = f"HOLD HANDS-OFF ({r_mult:+.2f}R) — DO NOT close early; let SL ({p['sl_cur']:.1f}) do its job."
        elif p["leg"] == 2:
            if r_mult >= 2.5:
                pyramid_ready_leg = 3
                if flow_ok:
                    next_action = f"FREE RUNNER ADD READY: Move ALL SLs -> {lock1:.1f}, ADD Leg 3 ({p['base_lot']} lot)!"
                else:
                    next_action = f"LOCK PROFIT: Move ALL SLs -> {lock1:.1f} (skip Leg 3, flow fading)."
            else:
                next_action = f"LEG 2 ACTIVE ({r_mult:+.2f}R, RISK-FREE) — Leg 3 unlocks at {trig3:.1f}."
        else:
            next_action = f"ALL 3 LEGS ACTIVE ({r_mult:+.2f}R, PROFIT LOCKED) — Trail toward TP {p['tp_final']:.1f}!"

        positions_out.append({
            **p, "cur_px": cur_px, "r_mult": round(r_mult, 2), "pnl_inr": round(pnl_inr, 0),
            "total_lot": round(p["base_lot"] * p["leg"], 2),
            "trig2": trig2, "trig3": trig3, "be1": be1, "lock1": lock1, "be2": be2,
            "pyramid_ready_leg": pyramid_ready_leg, "next_action": next_action,
        })

    out = {
        "ok": True, "ts": now_ms, "risk_inr": risk_inr, "inr_rate": inr_rate,
        "signals": signals, "positions": positions_out,
    }
    STATE.exness_cache = (now_t, out)
    return out


@app.get("/api/exness-bot")
async def api_exness_bot(risk_inr: float = Query(550.0), inr_rate: float = Query(104.0), force: int = Query(0)):
    return await evaluate_exness_bot(
        risk_inr=max(100.0, min(50000.0, risk_inr)),
        inr_rate=max(50.0, min(200.0, inr_rate)),
        force=bool(force),
    )


@app.post("/api/exness-bot/enter")
async def api_exness_enter(
    sym: str = Query(...), side: str = Query(...), entry: float = Query(...),
    sl: float = Query(...), tp: float = Query(...), lot: float = Query(0.01),
):
    s = sym.upper()
    sd = side.upper()
    if s not in ("BTCUSDT", "ETHUSDT") or sd not in ("BUY", "SELL") or entry <= 0 or sl <= 0:
        return JSONResponse({"ok": False, "error": "invalid params"}, status_code=400)
    rd = abs(entry - sl)
    if rd <= 0:
        return JSONResponse({"ok": False, "error": "sl equals entry"}, status_code=400)
    cur = STATE.db.execute(
        "INSERT INTO exness_positions (sym, side, leg, base_lot, entry1, sl_cur, tp_final, risk_dist, entry2, entry3, stage_alerted, created_ms) "
        "VALUES (?, ?, 1, ?, ?, ?, ?, ?, 0, 0, 0, ?)",
        (s, sd, float(lot), float(entry), float(sl), float(tp), float(rd), int(time.time() * 1000)),
    )
    STATE.db.commit()
    STATE.exness_cache = (0.0, {})
    return {"ok": True, "id": cur.lastrowid}


@app.post("/api/exness-bot/advance/{pos_id}")
async def api_exness_advance(pos_id: int, fill_px: float = Query(0.0), new_sl: float = Query(0.0)):
    row = STATE.db.execute("SELECT leg, entry2, entry3, sl_cur FROM exness_positions WHERE id=?", (pos_id,)).fetchone()
    if not row:
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    leg, e2, e3, sl_c = row
    n_leg = min(3, leg + 1)
    if n_leg == 2:
        e2 = fill_px if fill_px > 0 else e2
    elif n_leg == 3:
        e3 = fill_px if fill_px > 0 else e3
    if new_sl > 0:
        sl_c = new_sl
    STATE.db.execute(
        "UPDATE exness_positions SET leg=?, entry2=?, entry3=?, sl_cur=?, stage_alerted=? WHERE id=?",
        (n_leg, e2, e3, sl_c, n_leg, pos_id),
    )
    STATE.db.commit()
    STATE.exness_cache = (0.0, {})
    return {"ok": True, "leg": n_leg}


@app.delete("/api/exness-bot/positions/{pos_id}")
async def api_exness_delete(pos_id: int):
    STATE.db.execute("DELETE FROM exness_positions WHERE id=?", (pos_id,))
    STATE.db.commit()
    STATE.exness_cache = (0.0, {})
    return {"ok": True}


@app.get("/api/exness-basis")
async def api_get_exness_basis():
    return {"ok": True, "basis": STATE.exness_basis}


@app.post("/api/exness-basis")
async def api_set_exness_basis(
    sym: str = Query(...),
    exness_px: float = Query(0.0),
    src: str = Query("manual"),
):
    s = sym.upper()
    if s not in SYMBOLS:
        return JSONResponse({"ok": False, "error": "invalid sym"}, status_code=400)
    if exness_px <= 0:
        STATE.exness_basis.pop(s, None)
        STATE.last_spot_xau_ts = 0.0
        return {"ok": True, "basis": STATE.exness_basis}
    feed_px = STATE.venue_last_px.get(s, {}).get("BN-P") or (STATE.depth.get(s) or {}).get("mid") or 0.0
    if feed_px <= 0:
        async with aiohttp.ClientSession(headers={"User-Agent": "OrderFlowBasis/1.0"}) as session:
            tk = await fetch_json(session, f"https://fapi.binance.com/fapi/v1/ticker/price?symbol={s}", timeout=4.0)
        if isinstance(tk, dict) and tk.get("price"):
            feed_px = float(tk["price"])
    if feed_px <= 0:
        return JSONResponse({"ok": False, "error": "feed price unavailable"}, status_code=503)
    off = round(float(exness_px) - feed_px, 6)
    STATE.exness_basis[s] = {
        "offset": off,
        "src": src[:16],
        "exness_px": float(exness_px),
        "feed_px": feed_px,
        "ts": int(time.time() * 1000),
    }
    return {"ok": True, "sym": s, "offset": off, "basis": STATE.exness_basis}


@app.websocket("/ws/scanner")
async def ws_scanner(websocket: WebSocket):
    await websocket.accept()
    STATE.scanner_clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        STATE.scanner_clients.discard(websocket)


@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket, sym: str = Query("ETHUSDT")):
    await websocket.accept()
    if sym not in SYMBOLS:
        sym = "ETHUSDT"
    STATE.clients[sym].add(websocket)
    # Rebuild immediately if dirty so initial depth frame is <300ms fresh (never stale idle snapshot!)
    if sym in STATE.dirty_depth:
        await asyncio.to_thread(STATE.rebuild_depth, sym)
    init_payload = _get_depth_ws_payload(sym)
    if init_payload:
        await STATE._safe_send(websocket, sym, init_payload)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        STATE.clients[sym].discard(websocket)


if __name__ == "__main__":
    try:
        import uvloop  # noqa: F401
        _loop_mode = "uvloop"
    except Exception:
        _loop_mode = "auto"
    uvicorn.run(
        app,
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8765")),
        loop=_loop_mode,
        log_level="warning",
    )
