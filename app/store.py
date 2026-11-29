"""SQLite store for decisions and paper positions + JSON settings."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from pathlib import Path

DEFAULTS = {
    "decision_T": 60,          # seconds after launch (Gecko mode decides at its first poll, ~300 s)
    "threshold": 0.62,
    "require_strategy": True,  # only buy when an out-of-sample-validated rule matches (if any exist)
    "bankroll_sol": 1.0,       # PAPER bankroll
    "per_trade": 0.02,
    "max_open": 5,
    "daily_loss_limit": 0.1,
    "tp": 2.0, "sl": 0.6, "trail": 0.3, "max_minutes": 10,
    "pumpportal_api_key": "",  # optional: live trade stream (needs a funded PumpPortal key)
    "solana_rpc": "",          # optional: private RPC URL (Helius / QuickNode ...)
    "record_pumpfun": True,
    "record_launchpads": True,
    "retrain_hour": 4,         # local hour for the nightly walk-forward retrain
    "port": 8765,
}


def data_dir() -> Path:
    d = Path(os.environ.get("TRADEOFFICE_HOME") or (Path.home() / "TradeOfficeLab"))
    d.mkdir(parents=True, exist_ok=True)
    return d


def load_settings() -> dict:
    p = data_dir() / "settings.json"
    s = dict(DEFAULTS)
    try:
        s.update(json.loads(p.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        pass
    return s


def save_settings(s: dict) -> dict:
    clean = {k: s.get(k, v) for k, v in DEFAULTS.items()}
    for k, v in DEFAULTS.items():  # coerce types
        try:
            clean[k] = type(v)(clean[k]) if not isinstance(v, bool) else bool(clean[k])
        except (TypeError, ValueError):
            clean[k] = v
    (data_dir() / "settings.json").write_text(json.dumps(clean, indent=1), encoding="utf-8")
    return clean


def _np(o):
    try:
        return o.item()  # numpy scalars
    except AttributeError:
        return str(o)


def dumps(o) -> str:
    return json.dumps(o, ensure_ascii=False, default=_np)


class Store:
    def __init__(self, path: Path | None = None):
        self.path = path or (data_dir() / "lab.sqlite")
        self.db = sqlite3.connect(self.path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript("""
            CREATE TABLE IF NOT EXISTS decisions(mint TEXT, symbol TEXT, t INTEGER, buy INTEGER, score REAL, body TEXT);
            CREATE INDEX IF NOT EXISTS d_t ON decisions(t);
            CREATE TABLE IF NOT EXISTS positions(mint TEXT PRIMARY KEY, symbol TEXT, opened_ms INTEGER,
                closed_ms INTEGER, size_sol REAL, pnl_sol REAL, reason TEXT, body TEXT);
            CREATE TABLE IF NOT EXISTS log(t INTEGER, level TEXT, msg TEXT);
            """)

    def _x(self, sql, args=()):
        with self.lock:
            cur = self.db.execute(sql, args)
            self.db.commit()
            return cur

    def add_decision(self, mint, symbol, v):
        self._x("INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                (mint, symbol, int(v["t"]), int(bool(v["buy"])), float(v["score"]), dumps(v)))

    def decisions(self, limit=200):
        rows = self._x("SELECT mint,symbol,body FROM decisions ORDER BY t DESC LIMIT ?", (limit,)).fetchall()
        return [{"mint": m, "symbol": s, **json.loads(b)} for m, s, b in rows]

    def decisions_since(self, t_ms):
        rows = self._x("SELECT mint,body FROM decisions WHERE t>=?", (int(t_ms),)).fetchall()
        return {m: json.loads(b) for m, b in rows}

    def totals(self, since_ms=0):
        d = self._x("SELECT COUNT(*), COALESCE(SUM(buy),0) FROM decisions WHERE t>=?", (since_ms,)).fetchone()
        c = self._x("SELECT COUNT(*), COALESCE(SUM(pnl_sol),0), COALESCE(SUM(pnl_sol>0),0) FROM positions "
                    "WHERE closed_ms IS NOT NULL AND closed_ms>=?", (since_ms,)).fetchone()
        return {"decisions": d[0], "buys": d[1], "closed": c[0], "pnl_sol": round(c[1], 5), "wins": c[2]}

    def open_position(self, p):
        self._x("INSERT OR REPLACE INTO positions VALUES(?,?,?,?,?,?,?,?)",
                (p["mint"], p["symbol"], p["opened_ms"], None, p["size_sol"], None, None, dumps(p)))

    def update_position(self, p):
        self._x("UPDATE positions SET body=? WHERE mint=?", (dumps(p), p["mint"]))

    def close_position(self, p):
        self._x("UPDATE positions SET closed_ms=?, pnl_sol=?, reason=?, body=? WHERE mint=?",
                (p["closed_ms"], p["realized_sol"], p.get("reason"), dumps(p), p["mint"]))

    def open_positions(self):
        return [json.loads(b) for (b,) in self._x("SELECT body FROM positions WHERE closed_ms IS NULL").fetchall()]

    def closed_positions(self, limit=500):
        rows = self._x("SELECT body FROM positions WHERE closed_ms IS NOT NULL ORDER BY closed_ms DESC LIMIT ?",
                       (limit,)).fetchall()
        return [json.loads(b) for (b,) in rows]

    def log(self, msg, level="info"):
        self._x("INSERT INTO log VALUES(?,?,?)", (int(time.time() * 1000), level, msg[:2000]))

    def logs(self, limit=200):
        return [{"t": t, "level": lv, "msg": m} for t, lv, m in
                self._x("SELECT t,level,msg FROM log ORDER BY t DESC LIMIT ?", (limit,)).fetchall()]
