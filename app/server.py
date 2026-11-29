"""Local web server for the desktop app (http://127.0.0.1:8765, this computer only)."""
from __future__ import annotations

import asyncio
import json
import webbrowser
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .services import Services
from .store import DEFAULTS, save_settings

STATIC = Path(__file__).parent / "static"
svc: Services | None = None
on_show = None  # set by the desktop shell


@asynccontextmanager
async def lifespan(app: FastAPI):
    global svc
    svc = Services()
    svc.start()
    yield
    await svc.stop()


app = FastAPI(title="Trade Office Lab", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC)), name="static")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/status")
def status():
    return svc.status()


@app.get("/api/tokens")
def tokens(limit: int = 60):
    return svc.engine.snapshot_tokens(limit)


@app.get("/api/token/{mint}")
def token(mint: str):
    d = svc.engine.token_detail(mint)
    return d if d else JSONResponse({"error": "not found"}, status_code=404)


@app.get("/api/positions")
def positions():
    closed = svc.store.closed_positions(300)
    pnl = sum(p.get("realized_sol", 0) for p in closed)
    wins = sum(1 for p in closed if p.get("realized_sol", 0) > 0)
    curve, acc = [], 0.0
    for p in sorted(closed, key=lambda x: x.get("closed_ms", 0)):
        acc += p.get("realized_sol", 0)
        curve.append([p.get("closed_ms"), round(acc, 5)])
    return {"open": svc.engine.snapshot_positions(), "closed": closed[:100],
            "summary": {"closed": len(closed), "pnl_sol": round(pnl, 5),
                        "win_rate": round(wins / len(closed), 3) if closed else None},
            "equity": curve}


@app.get("/api/decisions")
def decisions(limit: int = 100):
    return svc.store.decisions(limit)


@app.get("/api/logs")
def logs():
    return svc.store.logs(150)


@app.get("/api/settings")
def get_settings():
    s = dict(svc.settings)
    for k in ("pumpportal_api_key", "solana_rpc"):
        s[k + "_set"] = bool(s.get(k))
        s[k] = ""  # never send secrets back to the page
    return s


@app.post("/api/settings")
async def set_settings(body: dict):
    s = dict(svc.settings)
    for k, v in body.items():
        if k not in DEFAULTS:
            continue
        if k in ("pumpportal_api_key", "solana_rpc") and v == "":
            continue  # empty field = keep the stored secret
        s[k] = v
    s = save_settings(s)
    svc.apply_settings(s)
    return {"ok": True, "note": "İşlem kaynağı değişiklikleri bir sonraki kayıt bölümünde (en geç 6 saat) ya da yeniden başlatınca geçerli olur."}


@app.get("/api/research")
def research():
    d = svc.reports / "daily"
    reps = []
    for p in sorted(d.glob("*.json"), reverse=True)[:30]:
        try:
            j = json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            continue
        finals = [dict(f, T=r["T"]) for r in j.get("per_T", []) for f in r.get("finals", [])]
        reps.append({"file": p.name, "date": j.get("date"), "label": j.get("label"), "tokens": j.get("tokens"),
                     "tested": j.get("total_hypotheses_tested"), "placebo": j.get("placebo_test_passes"),
                     "passed": [f for f in finals if f.get("test_pass")], "top": finals[:5]})
    rules = []
    for lbl in ("pumpfun", "launchpads"):
        p = svc.reports / f"rules_{lbl}.json"
        if p.exists():
            rules += [dict(r, label=lbl) for r in json.loads(p.read_text(encoding="utf-8"))]
    return {"reports": reps, "rules": rules, "retrain": svc.retrain}


@app.post("/api/retrain")
async def retrain():
    if svc.retrain["running"]:
        return JSONResponse({"ok": False, "msg": "zaten çalışıyor"})
    asyncio.create_task(svc.run_retrain())
    return {"ok": True}


@app.post("/api/show")
def show():
    if on_show:
        on_show()
    return {"ok": on_show is not None}


def main():
    import os
    import socket
    import sys

    import uvicorn

    from .store import data_dir, load_settings
    port = int(load_settings().get("port", 8765))
    url = f"http://127.0.0.1:{port}"
    open_browser = not os.environ.get("TRADEOFFICE_NO_BROWSER")
    with socket.socket() as sck:
        if sck.connect_ex(("127.0.0.1", port)) == 0:   # already running: just show it
            if open_browser:
                webbrowser.open(url)
            return
    if sys.stdout is None or sys.stderr is None:      # pythonw (no console): log to a file
        f = open(data_dir() / "app.log", "a", encoding="utf-8", buffering=1)
        sys.stdout = sys.stderr = f
    if open_browser:
        import threading
        threading.Timer(2.5, lambda: webbrowser.open(url)).start()
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
