"""Native desktop shell for Trade Office Lab (Windows).

* Own window (Edge WebView2 through pywebview), no browser tab.
* System-tray icon: closing the window only hides it, recording continues 24/7.
* Single instance: starting it again brings the existing window to the front.
* `TradeOfficeLab.exe --hidden` starts minimised to the tray (used by autostart).
* `TradeOfficeLab.exe --daily ...` runs the nightly retrain (frozen-exe subprocess).
* `TradeOfficeLab.exe --selftest` starts the server, checks the API, exits (CI).
"""
from __future__ import annotations

import os
import shutil
import socket
import sys
import threading
import time
import urllib.request
from pathlib import Path

APP_NAME = "Trade Office Lab"


def _resource(*p: str) -> Path:
    base = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent.parent))
    return base.joinpath(*p)


def _port() -> int:
    from .store import load_settings
    return int(load_settings().get("port", 8765))


def _alive(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _seed_data() -> None:
    """First run: copy the data collected in the cloud (bundled in the installer)."""
    from .store import data_dir
    home = data_dir()
    for sub in ("data/raw", "data/raw_pools", "reports"):
        src = _resource("seed", sub)
        if not src.exists():
            continue
        dst = home / sub
        for f in src.rglob("*"):
            if f.is_file():
                t = dst / f.relative_to(src)
                if not t.exists():
                    t.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(f, t)


def _log_to_file() -> None:
    if sys.stdout is None or sys.stderr is None or getattr(sys, "frozen", False):
        from .store import data_dir
        f = open(data_dir() / "app.log", "a", encoding="utf-8", buffering=1)
        sys.stdout = sys.stderr = f


def _start_server(port: int) -> threading.Thread:
    import uvicorn
    from .server import app
    cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", log_config=None)
    srv = uvicorn.Server(cfg)
    srv.install_signal_handlers = lambda: None  # not on the main thread
    th = threading.Thread(target=srv.run, name="server", daemon=True)
    th.start()
    for _ in range(200):
        if _alive(port):
            break
        time.sleep(0.1)
    return th


def _tray_image():
    from PIL import Image, ImageDraw
    ico = _resource("app", "static", "icon.png")
    if ico.exists():
        return Image.open(ico)
    im = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    d = ImageDraw.Draw(im)
    d.rounded_rectangle((2, 2, 62, 62), 14, fill=(20, 24, 33, 255))
    d.line((12, 46, 26, 30, 36, 38, 52, 16), fill=(44, 211, 140, 255), width=6)
    return im


def run_gui(hidden: bool) -> None:
    import webview  # pywebview
    port = _port()
    url = f"http://127.0.0.1:{port}"
    if _alive(port):  # already running: ask it to show its window
        try:
            urllib.request.urlopen(url + "/api/show", data=b"", timeout=3)
        except OSError:
            pass
        return
    _log_to_file()
    _seed_data()
    _start_server(port)

    state = {"quit": False}
    win = webview.create_window(APP_NAME, url, width=1360, height=860, min_size=(980, 640),
                                hidden=hidden, background_color="#0d1117", text_select=True)

    def show():
        win.show()
        win.restore()
        try:
            win.on_top = True
            win.on_top = False
        except Exception:  # noqa: BLE001
            pass

    def on_closing():
        if state["quit"]:
            return True
        win.hide()          # keep running in the tray
        return False

    win.events.closing += on_closing

    from . import server
    server.on_show = show

    tray = None
    try:
        import pystray

        def quit_app(icon, _item):
            state["quit"] = True
            icon.stop()
            win.destroy()

        tray = pystray.Icon("TradeOfficeLab", _tray_image(), APP_NAME + " (çalışıyor)", menu=pystray.Menu(
            pystray.MenuItem("Paneli aç", lambda i, it: show(), default=True),
            pystray.MenuItem("Kapat (kaydı durdur)", quit_app)))
        tray.run_detached()
    except Exception as e:  # noqa: BLE001
        print("tray unavailable:", repr(e))
        state["quit"] = True  # without a tray, closing the window quits

    webview.start(private_mode=False, storage_path=str(Path(os.environ.get("LOCALAPPDATA", Path.home())) /
                                                       "TradeOfficeLab" / "webview"))
    _flush()
    if tray is not None:
        try:
            tray.stop()
        except Exception:  # noqa: BLE001
            pass
    os._exit(0)


def _flush() -> None:
    """Close data files and save state before the process exits."""
    import asyncio
    from . import server
    svc = server.svc
    if svc is None or svc.loop is None:
        return
    async def _do():
        svc.shutdown()   # runs on the server's event loop, so no write can race the close
    try:
        asyncio.run_coroutine_threadsafe(_do(), svc.loop).result(timeout=20)
    except Exception as e:  # noqa: BLE001
        print("flush failed:", repr(e))


def selftest() -> int:
    os.environ.setdefault("TRADEOFFICE_HOME", str(Path.cwd() / "selftest_home"))
    log = open(Path.cwd() / "selftest.log", "w", encoding="utf-8", buffering=1)
    sys.stdout = sys.stderr = log
    _seed_data()
    port = _port()
    _start_server(port)
    ok = True
    for ep in ("/", "/api/status", "/api/tokens", "/api/positions", "/api/research", "/api/settings"):
        try:
            code = urllib.request.urlopen(f"http://127.0.0.1:{port}{ep}", timeout=10).status
        except OSError as e:
            code = repr(e)
        print("selftest", ep, code, flush=True)
        ok &= code == 200
    import webview  # noqa: F401  (import check for the GUI part)
    import pystray  # noqa: F401
    print("selftest", "OK" if ok else "FAIL", flush=True)
    return 0 if ok else 1


def main() -> None:
    args = sys.argv[1:]
    if args[:1] == ["--daily"]:
        sys.argv = [sys.argv[0]] + args[1:]
        from lab.daily import main as daily
        daily()
        return
    if args[:1] == ["--selftest"]:
        os._exit(selftest())
    run_gui(hidden="--hidden" in args)


if __name__ == "__main__":
    main()
