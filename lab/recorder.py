"""Forward recorder: captures EVERY new pump.fun token at launch and its first
N minutes of trades, so the dataset has no survivorship bias.

Sources (all public, read-only, no wallet):
  * PumpPortal websocket  wss://pumpportal.fun/api/data   (create / migration; per-token
    trade streams need a funded API key, so trades come from Solana RPC instead)
  * Solana RPC: every bonding-curve transaction of each token, decoded TradeEvent
  * token metadata URI (IPFS / pump.fun CDN) for social links
  * DexScreener /tokens/v1/solana/{mints}  for the end-of-run outcome snapshot

Output: gzip JSON lines, one record per message, each with `_t` (receive time,
unix ms) and `_k` (kind: create|trade|migrate|meta|dex|info).
"""
from __future__ import annotations

import asyncio
import gzip
import json
import os
import signal
import sys
import time
from pathlib import Path

import aiohttp
import websockets

import heapq

from .chain import Rpc
from .gecko import Gecko

WS_URL = os.environ.get("PUMPPORTAL_WS", "wss://pumpportal.fun/api/data")
DEX_URL = "https://api.dexscreener.com/tokens/v1/solana/"


def now_ms() -> int:
    return int(time.time() * 1000)


class Sink:
    """Hourly-rotated gzip jsonl writer."""

    def __init__(self, out_dir: Path, run_id: str):
        self.dir = out_dir
        self.dir.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id
        self.f = None
        self.hour = None
        self.n = 0
        self.last_flush = time.time()
        self.flush_s = 5.0
        self.listeners: list = []   # callables(rec) - used by the desktop app's live engine

    def write(self, rec: dict) -> None:
        now = time.gmtime()
        h = time.strftime("%Y%m%dT%H", now) + f"{now.tm_min // 10}"
        if h != self.hour:
            self.close()
            self.hour = h
            self.f = gzip.open(self.dir / f"{self.run_id}_{h}.jsonl.gz", "at", compresslevel=6)
        self.f.write(json.dumps(rec, separators=(",", ":")) + "\n")
        self.n += 1
        if time.time() - self.last_flush > self.flush_s:
            self.f.flush()   # gzip sync flush: data so far is readable even if the process is killed
            self.last_flush = time.time()
        for fn in self.listeners:
            try:
                fn(rec)
            except Exception as e:  # noqa: BLE001 - a listener must never break recording
                print("listener error:", repr(e), file=sys.stderr)

    def close(self) -> None:
        if self.f:
            self.f.close()
            self.f = None


class Recorder:
    def __init__(self, out_dir: Path, minutes: float, track_minutes: float = 30.0,
                 fetch_meta: bool = True, max_tracked: int = 4000, extra_minutes: float = 15):
        self.run_id = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
        self.sink = Sink(out_dir, self.run_id)
        self.deadline = time.time() + minutes * 60
        self.track_ms = track_minutes * 60_000
        self.fetch_meta = fetch_meta
        self.max_tracked = max_tracked
        self.extra_minutes = extra_minutes
        self.finished = False
        self.install_signals = True
        self.tracked: dict[str, int] = {}   # mint -> created_at ms
        self.all_mints: list[str] = []
        self.stats = {"create": 0, "trade": 0, "migrate": 0, "reconnects": 0, "meta_ok": 0, "meta_fail": 0}
        self.ws = None
        self.meta_q: asyncio.Queue = asyncio.Queue()
        self.enrich_q: asyncio.Queue = asyncio.Queue()
        self.enrich_done = 0
        self.enrich_skipped = 0
        self.max_backlog = int(os.environ.get("ENRICH_MAX_BACKLOG", "400"))
        self.api_key = os.environ.get("PUMPPORTAL_API_KEY", "")
        self.trade_ws = bool(self.api_key)
        # trade source: PumpPortal key (live stream) > private RPC (exact) > GeckoTerminal polling
        self.mode = "ws" if self.trade_ws else ("rpc" if os.environ.get("SOLANA_RPC") else "gecko")
        tm = self.track_ms
        self.poll_offsets = sorted({int(min(tm, x)) for x in (5 * 60_000, 15 * 60_000, tm)})
        self.gheap: list = []
        self.gpolls: dict[str, int] = {}
        self.stop = asyncio.Event()

    # ------------------------------------------------------------------ ws
    async def send(self, obj: dict) -> None:
        if self.ws is not None:
            await self.ws.send(json.dumps(obj))

    async def subscribe(self, mints: list[str]) -> None:
        for i in range(0, len(mints), 100):
            await self.send({"method": "subscribeTokenTrade", "keys": mints[i:i + 100]})

    async def unsubscribe(self, mints: list[str]) -> None:
        for i in range(0, len(mints), 100):
            await self.send({"method": "unsubscribeTokenTrade", "keys": mints[i:i + 100]})

    def handle(self, msg: dict, t: int) -> list[str]:
        """Record one message. Returns mints to subscribe to."""
        if not isinstance(msg, dict):
            return []
        tx = msg.get("txType")
        if tx == "create":
            kind = "create"
        elif tx in ("buy", "sell"):
            kind = "trade"
        elif tx in ("migrate", "migration") or msg.get("method") == "migration":
            kind = "migrate"
        else:
            self.sink.write({"_t": t, "_k": "info", **msg})
            return []
        self.stats[kind] += 1
        self.sink.write({"_t": t, "_k": kind, **msg})
        mint = msg.get("mint")
        if kind == "create" and mint and mint not in self.tracked:
            self.tracked[mint] = t
            self.all_mints.append(mint)
            uri = msg.get("uri")
            if self.fetch_meta and uri:
                self.meta_q.put_nowait((mint, uri))
            curve_key = msg.get("bondingCurveKey")
            if curve_key and self.mode != "ws":
                if self.mode == "gecko":
                    if len(self.gheap) // len(self.poll_offsets) < self.max_backlog:
                        for i, off in enumerate(self.poll_offsets):
                            heapq.heappush(self.gheap, (t + off, i == len(self.poll_offsets) - 1, mint, curve_key))
                    else:
                        self.enrich_skipped += 1
                        self.sink.write({"_t": t, "_k": "info", "enrich_skipped": mint})
                elif self.enrich_q.qsize() < self.max_backlog:
                    self.enrich_q.put_nowait((t + self.track_ms, mint, curve_key, msg.get("signature")))
                else:
                    self.enrich_skipped += 1
                    self.sink.write({"_t": t, "_k": "info", "enrich_skipped": mint})
            return [mint] if self.trade_ws else []
        return []

    async def ws_loop(self) -> None:
        backoff = 1
        while not self.stop.is_set():
            try:
                url = WS_URL + (f"?api-key={self.api_key}" if self.api_key else "")
                async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                              max_size=2 ** 22) as ws:
                    self.ws = ws
                    backoff = 1
                    await self.send({"method": "subscribeNewToken"})
                    await self.send({"method": "subscribeMigration"})
                    if self.tracked:
                        await self.subscribe(list(self.tracked))
                    async for raw in ws:
                        t = now_ms()
                        try:
                            msg = json.loads(raw)
                        except ValueError:
                            continue
                        new = self.handle(msg, t)
                        if new:
                            await self.subscribe(new)
                        if self.stop.is_set():
                            break
            except (OSError, websockets.WebSocketException) as e:
                self.stats["reconnects"] += 1
                self.sink.write({"_t": now_ms(), "_k": "info", "error": repr(e)[:300]})
                print(f"ws error: {e!r}; reconnect in {backoff}s", file=sys.stderr)
            finally:
                self.ws = None
            if not self.stop.is_set():
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    # ------------------------------------------------------------- pruning
    async def prune_loop(self) -> None:
        while not self.stop.is_set():
            await asyncio.sleep(15)
            t = now_ms()
            old = [m for m, c in self.tracked.items() if t - c > self.track_ms]
            if len(self.tracked) - len(old) > self.max_tracked:
                rest = sorted((c, m) for m, c in self.tracked.items() if m not in set(old))
                old += [m for _, m in rest[: len(self.tracked) - len(old) - self.max_tracked]]
            for m in old:
                self.tracked.pop(m, None)
            if old and self.trade_ws:
                try:
                    await self.unsubscribe(old)
                except websockets.WebSocketException:
                    pass

    # ------------------------------------------------------------- trades
    async def enrich_worker(self, rpc: Rpc, hard_deadline: float) -> None:
        while True:
            if time.time() > hard_deadline:
                return
            try:
                due, mint, curve_key, create_sig = await asyncio.wait_for(self.enrich_q.get(), timeout=2)
            except asyncio.TimeoutError:
                if self.stop.is_set() and self.enrich_q.empty():
                    return
                continue
            wait = due / 1000 - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            if time.time() > hard_deadline:
                self.sink.write({"_t": now_ms(), "_k": "info", "enrich_skipped": mint})
                return
            try:
                evs, info = await rpc.trades(mint, curve_key, until_ts=int(due / 1000) + 5)
                if info.get("incomplete"):
                    self.sink.write({"_t": now_ms(), "_k": "info", "enrich_skipped": mint})
                    continue
            except Exception as e:  # noqa: BLE001
                self.sink.write({"_t": now_ms(), "_k": "info", "enrich_error": mint, "error": repr(e)[:200]})
                continue
            self.sink.write({"_t": now_ms(), "_k": "t0", "mint": mint, **info})
            bal: dict[str, float] = {}
            last_ts, k = None, 0
            for ev in evs:
                if ev["sig"] == create_sig:
                    continue  # dev's initial buy is already in the create record
                k = k + 1 if ev["timestamp"] == last_ts else 0
                last_ts = ev["timestamp"]
                d = ev["tokenAmount"] if ev["isBuy"] else -ev["tokenAmount"]
                bal[ev["user"]] = max(0.0, bal.get(ev["user"], 0.0) + d)
                self.sink.write({
                    "_t": ev["timestamp"] * 1000 + min(k, 999), "_k": "trade", "src": "rpc",
                    "mint": mint, "txType": "buy" if ev["isBuy"] else "sell",
                    "traderPublicKey": ev["user"], "solAmount": ev["solAmount"],
                    "tokenAmount": ev["tokenAmount"], "vSolInBondingCurve": ev["vSol"],
                    "vTokensInBondingCurve": ev["vTok"], "newTokenBalance": bal[ev["user"]],
                    "slot": ev["slot"]})
                self.stats["trade"] += 1
            self.enrich_done += 1

    def resume(self, recs) -> int:
        """Continue after a restart: re-track tokens from recent raw records whose polls
        were not finished, and schedule the remaining polls (overdue ones run right away)."""
        from collections import defaultdict
        creates, polls, done = {}, defaultdict(int), set()
        for r in recs:
            k, m = r.get("_k"), r.get("mint")
            if not m:
                continue
            if k == "create":
                creates.setdefault(m, r)
            elif k == "gpoll":
                polls[m] += 1
                if r.get("final"):
                    done.add(m)
            elif k == "t0":
                done.add(m)
        now, n = now_ms(), 0
        last = len(self.poll_offsets) - 1
        for m, r in creates.items():
            t = int(r["_t"])
            if m in done or m in self.tracked or now - t > self.track_ms + 20 * 60_000:
                continue
            self.tracked[m] = t
            self.all_mints.append(m)
            key = r.get("bondingCurveKey")
            if self.mode == "gecko" and key:
                self.gpolls[m] = polls[m]
                for i, off in enumerate(self.poll_offsets):
                    if i >= polls[m]:
                        heapq.heappush(self.gheap, (max(t + off, now), i == last, m, key))
            elif self.mode == "rpc" and key:
                self.enrich_q.put_nowait((t + self.track_ms, m, key, r.get("signature")))
            n += 1
        return n

    async def gecko_worker(self, gk: Gecko, hard_deadline: float) -> None:
        polls = self.gpolls
        while True:
            if time.time() > hard_deadline:
                break
            if not self.gheap:
                if self.stop.is_set():
                    break
                await asyncio.sleep(1)
                continue
            due, final, mint, pool = self.gheap[0]
            if due / 1000 > time.time():
                await asyncio.sleep(min(1.0, due / 1000 - time.time()))
                continue
            heapq.heappop(self.gheap)
            tr = await gk.trades(pool)
            t = now_ms()
            if tr is None:
                self.sink.write({"_t": t, "_k": "info", "gecko_fail": mint, "final": final})
                if final:
                    self.enrich_skipped += 1
                continue
            polls[mint] = polls.get(mint, 0) + 1
            self.sink.write({"_t": t, "_k": "gpoll", "mint": mint, "n": len(tr), "final": final,
                             "trades": tr})
            self.stats["trade"] += len(tr)
            if final:
                self.sink.write({"_t": t, "_k": "t0", "mint": mint, "src": "gecko", "polls": polls.pop(mint)})
                self.enrich_done += 1

    # ------------------------------------------------------------ metadata
    async def meta_loop(self, session: aiohttp.ClientSession) -> None:
        gateways = ["https://ipfs.io/ipfs/", "https://gateway.pinata.cloud/ipfs/", "https://dweb.link/ipfs/"]

        async def fetch_json(uri: str):
            urls = [uri]
            if "/ipfs/" in uri:
                cid = uri.split("/ipfs/", 1)[1]
                urls = [g + cid for g in gateways]
            for u in urls:
                try:
                    async with session.get(u, timeout=aiohttp.ClientTimeout(total=12)) as r:
                        if r.status == 200:
                            return await r.json(content_type=None)
                except Exception:  # noqa: BLE001
                    continue
            raise ValueError("no gateway")

        async def one(mint: str, uri: str) -> None:
            try:
                j = await fetch_json(uri)
                rec = {"_t": now_ms(), "_k": "meta", "mint": mint}
                for key in ("twitter", "telegram", "website", "showName", "createdOn"):
                    if key in j:
                        rec[key] = j.get(key)
                rec["desc_len"] = len(str(j.get("description") or ""))
                rec["desc"] = str(j.get("description") or "")[:280]
                self.sink.write(rec)
                self.stats["meta_ok"] += 1
            except Exception:  # noqa: BLE001 - best effort
                self.stats["meta_fail"] += 1

        sem = asyncio.Semaphore(6)

        async def guarded(m, u):
            async with sem:
                await one(m, u)

        tasks = set()
        while not self.stop.is_set() or not self.meta_q.empty():
            try:
                mint, uri = await asyncio.wait_for(self.meta_q.get(), timeout=1)
            except asyncio.TimeoutError:
                continue
            task = asyncio.create_task(guarded(mint, uri))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
        if tasks:
            await asyncio.wait(tasks, timeout=20)

    # ------------------------------------------------------------- outcome
    async def dex_snapshot(self, session: aiohttp.ClientSession, label: str) -> None:
        mints = list(self.all_mints)
        for i in range(0, len(mints), 30):
            chunk = mints[i:i + 30]
            for attempt in range(3):
                try:
                    async with session.get(DEX_URL + ",".join(chunk),
                                           timeout=aiohttp.ClientTimeout(total=15)) as r:
                        if r.status == 429:
                            await asyncio.sleep(5)
                            continue
                        data = await r.json(content_type=None)
                    break
                except Exception:  # noqa: BLE001
                    data = None
                    await asyncio.sleep(2)
            t = now_ms()
            for p in data or []:
                base = (p.get("baseToken") or {}).get("address")
                self.sink.write({
                    "_t": t, "_k": "dex", "label": label, "mint": base,
                    "dexId": p.get("dexId"), "pair": p.get("pairAddress"),
                    "priceUsd": p.get("priceUsd"), "priceNative": p.get("priceNative"),
                    "fdv": p.get("fdv"), "marketCap": p.get("marketCap"),
                    "liquidityUsd": (p.get("liquidity") or {}).get("usd"),
                    "volume": p.get("volume"), "txns": p.get("txns"),
                    "pairCreatedAt": p.get("pairCreatedAt"),
                    "socials": [s.get("type") for s in (p.get("info") or {}).get("socials", [])],
                })
            await asyncio.sleep(0.25)  # stay well under 300 req/min

    async def status_loop(self) -> None:
        while not self.finished:
            await asyncio.sleep(60)
            s = dict(self.stats, tracked=len(self.tracked), rows=self.sink.n,
                     enrich_done=self.enrich_done, enrich_backlog=self.enrich_q.qsize() + len(self.gheap),
                     enrich_skipped=self.enrich_skipped)
            print(time.strftime("%H:%M:%S"), json.dumps(s), flush=True)
            self.sink.write({"_t": now_ms(), "_k": "info", "stats": s})

    async def run(self) -> dict:
        loop = asyncio.get_running_loop()
        for sig in ((signal.SIGINT, signal.SIGTERM) if self.install_signals else ()):
            try:
                loop.add_signal_handler(sig, self.stop.set)
            except NotImplementedError:
                pass
        headers = {"User-Agent": "research-recorder/0.1"}
        async with aiohttp.ClientSession(headers=headers) as session:
            rpc = Rpc(session, rps=float(os.environ.get("RPC_RPS", "3.5")))
            hard = self.deadline + self.track_ms / 1000 + self.extra_minutes * 60
            rpc.deadline = hard
            tasks = [asyncio.create_task(c) for c in (
                self.ws_loop(), self.prune_loop(), self.meta_loop(session))]
            gk = Gecko(session)
            gk.deadline = hard
            if self.mode == "gecko":
                workers = [asyncio.create_task(self.gecko_worker(gk, hard))]
            else:
                workers = [asyncio.create_task(self.enrich_worker(rpc, hard)) for _ in range(3)]
            print("trade source:", self.mode, flush=True)
            while time.time() < self.deadline and not self.stop.is_set():
                await asyncio.sleep(1)
            self.stop.set()
            if self.ws is not None:
                await self.ws.close()
            await asyncio.wait(tasks, timeout=30)
            print(f"recording stopped; finishing trade backfill (backlog {self.enrich_q.qsize()})", flush=True)
            status = asyncio.create_task(self.status_loop())
            await asyncio.wait(workers, timeout=max(1.0, hard - time.time() + 60))
            for w in workers:
                w.cancel()
            self.finished = True
            status.cancel()
            self.stats["rpc_calls"], self.stats["rpc_errors"] = rpc.calls, rpc.errors
            self.stats["gecko_calls"], self.stats["gecko_errors"] = gk.calls, gk.errors
            print("taking DexScreener outcome snapshot for", len(self.all_mints), "mints", flush=True)
            await self.dex_snapshot(session, "end_of_run")
        self.sink.close()
        return dict(self.stats, mints=len(self.all_mints), rows=self.sink.n, run_id=self.run_id,
                    enrich_done=self.enrich_done, enrich_skipped=self.enrich_skipped)


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--track-minutes", type=float, default=30)
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--no-meta", action="store_true")
    ap.add_argument("--extra-minutes", type=float, default=15)
    a = ap.parse_args()
    rec = Recorder(Path(a.out), a.minutes, a.track_minutes, fetch_meta=not a.no_meta,
                   extra_minutes=a.extra_minutes)
    print(json.dumps(asyncio.run(rec.run())))


if __name__ == "__main__":
    main()
