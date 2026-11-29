"""Background services of the desktop app, all in one asyncio loop:
  * pump.fun recorder (+ live engine attached to its sink)
  * launchpad recorder
  * nightly walk-forward retrain (subprocess, so the UI stays responsive)
Recorders restart in fresh 6-hour segments so files stay small and a crash
loses at most one segment.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from lab.pools import PoolRecorder
from lab.recorder import Recorder

from .live import LiveEngine, load_rules
from .store import Store, data_dir, load_settings

SEGMENT_MIN = 60 * 24 * 365 * 10   # record continuously (files still rotate every 10 min)
RESUME_MIN = 50                    # on start, re-read this much recent raw data to continue


def recent_records(d: Path, minutes: float = RESUME_MIN) -> list:
    """Raw records written in the last `minutes` (tolerates a file cut by a crash)."""
    from lab.dataset import iter_raw
    if not d.exists():
        return []
    cut = time.time() - minutes * 60
    files = sorted(str(f) for f in d.glob("*.jsonl.gz") if f.stat().st_mtime >= cut)
    lo = (cut - 40 * 60) * 1000
    recs = [r for r in iter_raw(files) if r.get("_t", 0) >= lo]
    recs.sort(key=lambda r: r["_t"])
    return recs


class Services:
    def __init__(self):
        self.home = data_dir()
        self.raw = self.home / "data" / "raw"
        self.raw_pools = self.home / "data" / "raw_pools"
        self.reports = self.home / "reports"
        self.store = Store()
        self.settings = load_settings()
        self.engine = LiveEngine(self.store, self.settings, load_rules(self.reports / "rules_pumpfun.json"))
        self.rec: Recorder | None = None
        self.pools: PoolRecorder | None = None
        self.tasks: list[asyncio.Task] = []
        self.retrain = {"running": False, "last": None, "last_rc": None}
        self.started = time.time()
        self.state_path = self.home / "state" / "engine.json"
        self.loop: asyncio.AbstractEventLoop | None = None
        self.resumed = {"tokens": 0, "pump_pending": 0, "pool_pending": 0, "positions": len(self.engine.positions)}

    def apply_settings(self, s: dict) -> None:
        self.settings.update(s)
        self.engine.s = self.settings
        self.engine.set_rules(load_rules(self.reports / "rules_pumpfun.json"))

    def _env(self) -> None:
        os.environ["PUMPPORTAL_API_KEY"] = self.settings.get("pumpportal_api_key", "")
        os.environ["SOLANA_RPC"] = self.settings.get("solana_rpc", "")

    async def pump_loop(self) -> None:
        while True:
            if not self.settings.get("record_pumpfun", True):
                await asyncio.sleep(10)
                continue
            self._env()
            self.rec = Recorder(self.raw, SEGMENT_MIN, 30, extra_minutes=10)
            self.rec.install_signals = False
            self.rec.sink.listeners.append(self.engine.on_record)
            recs = await asyncio.to_thread(recent_records, self.raw)
            self.resumed["pump_pending"] = self.rec.resume(recs)
            self.store.log(f"pump.fun kaydı başladı (işlem kaynağı: {self.rec.mode}); "
                           f"kaldığı yerden devam: {self.resumed['pump_pending']} token takibe alındı")
            try:
                await self.rec.run()
            except Exception as e:  # noqa: BLE001
                self.store.log(f"pump.fun kaydı hata: {e!r}", "error")
                await asyncio.sleep(10)

    async def pools_loop(self) -> None:
        while True:
            if not self.settings.get("record_launchpads", True):
                await asyncio.sleep(10)
                continue
            self.pools = PoolRecorder(self.raw_pools, SEGMENT_MIN, 30)
            recs = await asyncio.to_thread(recent_records, self.raw_pools)
            self.resumed["pool_pending"] = self.pools.resume(recs)
            self.store.log(f"platform kaydı başladı (Meteora, PumpSwap, LaunchLab ...); "
                           f"kaldığı yerden devam: {self.resumed['pool_pending']} havuz")
            try:
                await self.pools.run()
            except Exception as e:  # noqa: BLE001
                self.store.log(f"platform kaydı hata: {e!r}", "error")
                await asyncio.sleep(10)

    async def tick_loop(self) -> None:
        while True:
            await asyncio.sleep(1)
            try:
                self.engine.tick()
            except Exception as e:  # noqa: BLE001
                self.store.log(f"motor hata: {e!r}", "error")

    async def retrain_loop(self) -> None:
        last_day = None
        await asyncio.sleep(120)
        last = self.retrain.get("last") or 0
        if last and time.time() - last > 26 * 3600:      # missed while the computer was off
            self.store.log("kaçırılan gece eğitimi şimdi yapılıyor")
            await self.run_retrain()
        while True:
            await asyncio.sleep(30)
            now = dt.datetime.now()
            if now.hour == int(self.settings.get("retrain_hour", 4)) and last_day != now.date():
                last_day = now.date()
                await self.run_retrain()

    # ------------------------------------------------------------ persistence
    def save_state(self) -> None:
        import json
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        d = self.engine.state_dict()
        d["retrain"] = {k: self.retrain.get(k) for k in ("last", "last_rc")}
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, self.state_path)

    def load_state(self) -> None:
        import json
        try:
            d = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        self.engine.load_state(d)
        self.retrain.update(d.get("retrain") or {})

    async def state_loop(self) -> None:
        while True:
            await asyncio.sleep(120)
            try:
                await asyncio.to_thread(self.save_state)
            except Exception as e:  # noqa: BLE001
                self.store.log(f"durum kaydı hata: {e!r}", "error")

    async def boot(self) -> None:
        """Continue where we left off: history state + replay of the last minutes."""
        self.load_state()
        recs = await asyncio.to_thread(recent_records, self.raw)
        decided = self.store.decisions_since(int(time.time() * 1000) - RESUME_MIN * 60_000 * 2)
        self.resumed["tokens"] = self.engine.replay(recs, decided)
        if recs or self.engine.positions:
            self.store.log(f"kaldığı yerden devam: {self.resumed['tokens']} canlı token, "
                           f"{len(self.engine.positions)} açık kağıt pozisyon geri yüklendi")
        for c in (self.pump_loop(), self.pools_loop(), self.tick_loop(), self.retrain_loop(), self.state_loop()):
            self.tasks.append(asyncio.create_task(c))

    def shutdown(self) -> None:
        """Flush everything to disk (called on exit, from the event loop thread)."""
        for r in (self.rec, self.pools):
            if r is not None:
                r.sink.close()
        try:
            self.save_state()
        except Exception:  # noqa: BLE001
            pass
        self.store.log("program kapatıldı; veriler kaydedildi")

    async def run_retrain(self) -> int:
        if self.retrain["running"]:
            return -1
        self.retrain["running"] = True
        self.store.log("gece eğitimi başladı (walk-forward + plasebo)")
        root = Path(__file__).resolve().parent.parent
        head = [sys.executable, "--daily"] if getattr(sys, "frozen", False) else [sys.executable, "-m", "lab.daily"]
        cmd = [*head, "--raw", str(self.raw), "--raw-pools", str(self.raw_pools),
               "--out", str(self.reports / "daily")]
        kw = {"creationflags": 0x08000000} if os.name == "nt" else {}  # CREATE_NO_WINDOW
        proc = await asyncio.create_subprocess_exec(*cmd, cwd=str(root if root.exists() else self.home),
                                                    stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.STDOUT, **kw)
        out, _ = await proc.communicate()
        (self.reports).mkdir(parents=True, exist_ok=True)
        (self.reports / "last_retrain.log").write_bytes(out or b"")
        self.retrain.update(running=False, last=time.time(), last_rc=proc.returncode)
        self.engine.set_rules(load_rules(self.reports / "rules_pumpfun.json"))
        self.store.log(f"gece eğitimi bitti (kod {proc.returncode}); kalıcı kural: {len(self.engine.rules)}")
        return proc.returncode

    async def demo_loop(self, path: str) -> None:
        """Developer aid: replay a recorded/synthetic file into the engine (TRADEOFFICE_DEMO=file)."""
        from lab.dataset import iter_raw
        recs = sorted(iter_raw([path]), key=lambda r: r["_t"])
        shift = int(time.time() * 1000) - recs[-1]["_t"] - 1000
        for i, r in enumerate(recs):
            r["_t"] += shift
            self.engine.on_record(r)
            if i % 2000 == 0:
                await asyncio.sleep(0)
        self.store.log(f"demo verisi yüklendi: {len(recs)} kayıt")

    def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        demo = os.environ.get("TRADEOFFICE_DEMO")
        if demo:
            self.tasks = [asyncio.create_task(c) for c in (self.demo_loop(demo), self.tick_loop())]
        else:
            self.tasks = [asyncio.create_task(self.boot())]

    async def stop(self) -> None:
        for t in self.tasks:
            t.cancel()
        self.shutdown()

    def status(self) -> dict:
        def size(p: Path) -> int:
            return sum(f.stat().st_size for f in p.glob("*.gz")) if p.exists() else 0
        du = shutil.disk_usage(self.home)
        rec = self.rec
        return {
            "uptime_s": round(time.time() - self.started),
            "home": str(self.home),
            "pump": None if rec is None else {**rec.stats, "mode": rec.mode, "tracked": len(rec.tracked),
                                              "backlog": len(rec.gheap) + rec.enrich_q.qsize(),
                                              "enrich_done": rec.enrich_done, "rows": rec.sink.n},
            "pools": None if self.pools is None else self.pools.stats,
            "engine": self.engine.counts | {"open": len(self.engine.positions), "rules": len(self.engine.rules),
                                            "smart_wallets": len(self.engine.smart), "bots": len(self.engine.bots)},
            "data_mb": round((size(self.raw) + size(self.raw_pools)) / 1e6, 1),
            "disk_free_gb": round(du.free / 1e9, 1),
            "retrain": self.retrain,
            "resumed": self.resumed,
            "totals": self.store.totals(),
            "today": self.store.totals(int(dt.datetime.combine(dt.date.today(), dt.time()).timestamp() * 1000)),
            "launches_per_min": self.engine.launches_per_min(120),
            "settings": {k: self.settings.get(k) for k in ("decision_T", "threshold", "per_trade", "bankroll_sol",
                                                           "max_open", "tp", "sl", "trail", "max_minutes")},
        }
