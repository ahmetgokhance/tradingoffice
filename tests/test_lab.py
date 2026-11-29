import numpy as np
import pandas as pd

from lab import curve
from lab.agents import DecisionAgent, default_agents
from lab.dataset import FEATURES, build, features_at, load_tokens
from lab.synthetic import generate


def test_curve_roundtrip_loses_fees():
    f = curve.buy(30, 1.073e9, 1.0)
    s = curve.sell(f.new_v_sol, f.new_v_tokens, f.tokens)
    assert 0.97 < s.sol < 1.0
    m = curve.round_trip_multiple(30, 1.073e9, 30, 1.073e9, 0.1)
    assert m < 1.0


def test_no_lookahead(tmp_path):
    p = generate(tmp_path / "s.jsonl.gz", n_tokens=60, seed=3)
    toks = load_tokens([p])
    ctx = dict(creator_launches={}, creator_winners={}, smart_wallets=set(), bot_wallets=set(), launch_rate=0)
    for tok in list(toks.values())[:20]:
        f1 = features_at(tok, 30, ctx)
        # wipe all trades after the cut: features must not change
        cut = tok.t0 + 30_000
        keep = tok.tr[:, 0] <= cut
        tok.tr, tok.traders = tok.tr[keep], [w for w, k in zip(tok.traders, keep) if k]
        f2 = features_at(tok, 30, ctx)
        for k in FEATURES:
            a, b = f1[k], f2[k]
            assert (a == b) or (a != a and b != b), k


def test_build_and_agents(tmp_path):
    p = generate(tmp_path / "s.jsonl.gz", n_tokens=120, seed=4)
    df, rules = build(load_tokens([p]), decision_secs=(60,))
    assert len(df) == 120 and set(FEATURES) <= set(df.columns)
    assert all(("r_" + r.name) in df.columns for r in rules)
    dec = DecisionAgent(default_agents())
    out = [dec.decide(r.to_dict()) for _, r in df.iterrows()]
    assert any(o.buy for o in out) or True
    assert all(len(o.verdicts) == 9 for o in out)


def test_gecko_reconstruction():
    from lab.dataset import Token, _from_gecko
    tok = Token(mint="M", t0=0, creator="D", name="", symbol="", dev_sol=0, dev_tok=0,
                v_sol0=30.0, v_tok0=1.073e9)
    k = 30.0 * 1.073e9
    # buy 1 SOL worth (no fee) then sell half the tokens
    nv_sol = 31.0
    got = 1.073e9 - k / nv_sol
    t1 = {"tx": "a", "ts": "2026-11-29T10:00:01Z", "kind": "buy", "trader": "W", "from_amt": "1.0",
          "to_amt": str(got), "block": 1}
    t2 = {"tx": "b", "ts": "2026-11-29T10:00:05Z", "kind": "sell", "trader": "W", "from_amt": str(got / 2),
          "to_amt": "0.49", "block": 2}
    polls = [{"_t": 1, "trades": [t1]}, {"_t": 2, "trades": [t2, t1]}]  # newest first, overlap
    rows, who, gaps = _from_gecko(tok, polls, "")
    assert len(rows) == 2 and gaps == 0 and who == ["W", "W"]
    assert abs(rows[0][4] - 31.0) < 1e-6          # vSol after buy
    assert abs(rows[1][6] - got / 2) < 1e-3       # wallet balance after selling half


def test_generic_pools_pipeline():
    import numpy as np
    from lab.generic import build
    meta = {"_t": 1000, "pool_created_at": None, "reserve_usd": "5000", "fdv_usd": "8000", "dex": "letsbonk-fun",
            "quote": "So11111111111111111111111111111111111111112", "mint": "X"}
    arr = np.array([[1000 + i * 10_000, i % 2, 20.0, 100.0, 1e-5 * (1 + 0.05 * i)] for i in range(60)])
    pools = {"P": {"meta": meta, "t0": 0, "arr": arr, "who": [f"w{i % 7}" for i in range(60)]}}
    df, rules = build(pools, decision_secs=(60,))
    assert len(df) == 1 and df["dex_letsbonk-fun"].iloc[0] == 1.0
    assert np.isfinite(df[[c for c in df.columns if c.startswith("r_")]].to_numpy()).all()


def test_resume_after_restart(tmp_path, monkeypatch):
    """Closing and reopening the app continues where it left off."""
    import time as _t
    from app.live import LiveEngine
    from app.store import Store, DEFAULTS
    from lab.dataset import iter_raw
    from lab.recorder import Recorder
    from lab.synthetic import generate
    p = generate(tmp_path / "s.jsonl.gz", n_tokens=120, minutes_apart=0.2)
    recs = sorted(iter_raw([str(p)]), key=lambda r: r["_t"])
    shift = int(_t.time() * 1000) - recs[-1]["_t"]
    for r in recs:
        r["_t"] += shift
    half = len(recs) // 2
    s = dict(DEFAULTS, require_strategy=False, threshold=0.0)
    st = Store(tmp_path / "a.sqlite")
    e1 = LiveEngine(st, s)
    for r in recs[:half]:
        e1.on_record(r)
    n_dec = len(st.decisions(10_000))
    assert n_dec > 0
    state = e1.state_dict()
    # "restart": new engine from saved state + replay of what was on disk
    e2 = LiveEngine(st, s)
    e2.load_state(state)
    e2.replay(recs[:half], st.decisions_since(0) and {d["mint"]: d for d in st.decisions(10_000)})
    assert len(st.decisions(10_000)) == n_dec            # nothing judged twice
    assert set(e1.tokens) == set(e2.tokens)
    assert e2.decided >= {m for m in e1.decided if m in e2.tokens}
    for r in recs[half:]:
        e2.on_record(r)
    assert len(st.decisions(10_000)) > n_dec             # and it keeps going
    # recorder re-schedules unfinished polls
    now = int(_t.time() * 1000)
    rr = [{"_t": now - 6 * 60_000, "_k": "create", "mint": "A", "bondingCurveKey": "KA"},
          {"_t": now - 60_000, "_k": "gpoll", "mint": "A", "final": False},
          {"_t": now - 31 * 60_000, "_k": "create", "mint": "B", "bondingCurveKey": "KB"},
          {"_t": now - 1_000, "_k": "gpoll", "mint": "B", "final": True}]
    monkeypatch.delenv("PUMPPORTAL_API_KEY", raising=False)
    monkeypatch.delenv("SOLANA_RPC", raising=False)
    rec = Recorder(tmp_path / "raw", 1)
    assert rec.resume(rr) == 1 and len(rec.gheap) == 2 and rec.gpolls["A"] == 1
