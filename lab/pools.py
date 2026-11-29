"""Multi-launchpad recorder (everything that is NOT the pump.fun bonding curve):
letsbonk.fun, Raydium LaunchLab, Meteora (DBC / DLMM / DAMM), PumpSwap (= pump.fun
tokens after graduation), Orca, stonkfun, moonshot, ...

Source: GeckoTerminal public API (no key)
  * /networks/solana/new_pools  polled every ~30 s  -> every new pool at creation time
  * /pools/{pool}/trades        polled at +5, +15, +track minutes
Runs as a separate CI job so it has its own rate limit.
Output records: _k = pool | gpoll | t0 | info  (same sink format as recorder.py)
"""
from __future__ import annotations

import asyncio
import heapq
import json
import os
import time
from pathlib import Path

import aiohttp

from .gecko import Gecko, iso_ms
from .recorder import Sink, now_ms

SKIP_DEX = set(filter(None, os.environ.get("POOLS_SKIP_DEX", "pump-fun").split(",")))


class PoolRecorder:
    def __init__(self, out_dir: Path, minutes: float, track_minutes: float = 30, max_pools: int = 6000,
                 rpm: float = 20, pages: int = 1):
        self.run_id = "pools_" + time.strftime("%Y%m%dT%H%M%S", time.gmtime())
        self.sink = Sink(out_dir, self.run_id)
        self.deadline = time.time() + minutes * 60
        self.track_ms = int(track_minutes * 60_000)
        self.offsets = sorted({min(self.track_ms, x) for x in (5 * 60_000, 15 * 60_000, self.track_ms)})
        self.seen: set[str] = set()
        self.heap: list = []
        self.max_pools = max_pools
        self.rpm, self.pages = rpm, pages
        self.stats = {"pools": 0, "polls": 0, "trades": 0, "skipped_budget": 0}
        self.npolls: dict[str, int] = {}
        self.stop = asyncio.Event()

    def resume(self, recs) -> int:
        """Continue after a restart: remember seen pools, reschedule unfinished polls."""
        from collections import defaultdict
        pools, polls, done = {}, defaultdict(int), set()
        for r in recs:
            k, a = r.get("_k"), r.get("pool")
            if not a:
                continue
            if k == "pool":
                pools.setdefault(a, r)
                self.seen.add(a)
            elif k == "gpoll":
                polls[a] += 1
                if r.get("final"):
                    done.add(a)
            elif k == "t0":
                done.add(a)
        now, n, last = now_ms(), 0, len(self.offsets) - 1
        for a, r in pools.items():
            created = r.get("pool_created_at")
            c_ms = iso_ms(created) if created else int(r["_t"])
            if a in done or now - c_ms > self.track_ms + 20 * 60_000:
                continue
            self.npolls[a] = polls[a]
            for i, off in enumerate(self.offsets):
                if i >= polls[a]:
                    heapq.heappush(self.heap, (max(c_ms + off, now), i == last, a, r.get("mint", "")))
            n += 1
        return n

    async def discover(self, gk: Gecko) -> None:
        while time.time() < self.deadline and not self.stop.is_set():
            for page in range(1, self.pages + 1):
                j = await gk.get("/new_pools", {"page": page, "include": "base_token,dex"})
                if not j:
                    continue
                t = now_ms()
                for d in j.get("data") or []:
                    a = d.get("attributes") or {}
                    rel = d.get("relationships") or {}
                    dex = ((rel.get("dex") or {}).get("data") or {}).get("id", "")
                    addr = a.get("address")
                    if not addr or addr in self.seen or dex in SKIP_DEX:
                        continue
                    self.seen.add(addr)
                    base = ((rel.get("base_token") or {}).get("data") or {}).get("id", "").replace("solana_", "")
                    quote = ((rel.get("quote_token") or {}).get("data") or {}).get("id", "").replace("solana_", "")
                    created = a.get("pool_created_at")
                    rec = {"_t": t, "_k": "pool", "pool": addr, "dex": dex, "mint": base, "quote": quote,
                           "name": a.get("name"), "pool_created_at": created,
                           "reserve_usd": a.get("reserve_in_usd"), "fdv_usd": a.get("fdv_usd"),
                           "mcap_usd": a.get("market_cap_usd"),
                           "price_usd": a.get("base_token_price_usd"),
                           "price_native": a.get("base_token_price_native_currency"),
                           "tx": a.get("transactions"), "volume": a.get("volume_usd"),
                           "price_change": a.get("price_change_percentage")}
                    self.sink.write(rec)
                    self.stats["pools"] += 1
                    c_ms = iso_ms(created) if created else t
                    if len(self.heap) // len(self.offsets) >= self.max_pools:
                        self.stats["skipped_budget"] += 1
                        continue
                    for i, off in enumerate(self.offsets):
                        heapq.heappush(self.heap, (c_ms + off, i == len(self.offsets) - 1, addr, base))
            try:
                await asyncio.wait_for(self.stop.wait(), 30)
            except asyncio.TimeoutError:
                pass

    async def poller(self, gk: Gecko, hard: float) -> None:
        polls = self.npolls
        while time.time() < hard and not self.stop.is_set():
            if not self.heap:
                if time.time() > self.deadline:
                    break
                await asyncio.sleep(1)
                continue
            due, final, pool, mint = self.heap[0]
            if due / 1000 > time.time():
                await asyncio.sleep(min(1.0, due / 1000 - time.time()))
                continue
            heapq.heappop(self.heap)
            tr = await gk.trades(pool)
            t = now_ms()
            if tr is None:
                continue
            polls[pool] = polls.get(pool, 0) + 1
            self.stats["polls"] += 1
            self.stats["trades"] += len(tr)
            self.sink.write({"_t": t, "_k": "gpoll", "pool": pool, "mint": mint, "n": len(tr),
                             "final": final, "trades": tr})
            if final:
                self.sink.write({"_t": t, "_k": "t0", "pool": pool, "mint": mint, "src": "gecko_pool",
                                 "polls": polls.pop(pool)})

    async def status(self, gk: Gecko) -> None:
        while True:
            await asyncio.sleep(60)
            s = dict(self.stats, backlog=len(self.heap), calls=gk.calls, errors=gk.errors)
            print(time.strftime("%H:%M:%S"), json.dumps(s), flush=True)
            self.sink.write({"_t": now_ms(), "_k": "info", "stats": s})

    async def run(self) -> dict:
        hard = self.deadline + self.track_ms / 1000 + 10 * 60
        async with aiohttp.ClientSession(headers={"User-Agent": "research-recorder/0.1"}) as session:
            gk = Gecko(session, rpm=self.rpm)
            gk.deadline = hard
            st = asyncio.create_task(self.status(gk))
            await asyncio.wait([asyncio.create_task(self.discover(gk)),
                                asyncio.create_task(self.poller(gk, hard))],
                               timeout=max(1, hard - time.time() + 30))
            st.cancel()
        self.sink.close()
        return dict(self.stats, run_id=self.run_id)


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--track-minutes", type=float, default=30)
    ap.add_argument("--out", default="data/raw_pools")
    a = ap.parse_args()
    print(json.dumps(asyncio.run(PoolRecorder(Path(a.out), a.minutes, a.track_minutes).run())))


if __name__ == "__main__":
    main()
