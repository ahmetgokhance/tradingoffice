"""Live engine for the desktop app: follows every new pump.fun token, runs the
agent pipeline at the decision time, and manages PAPER positions only.

Inputs arrive as recorder records (the recorder's Sink calls on_record):
  create   -> new token
  trade    -> live trade (PumpPortal API-key stream)
  gpoll    -> GeckoTerminal poll (delayed trades; decisions happen at poll time)
  migrate  -> graduation
  meta     -> socials
Fills use the bonding-curve state *at the moment we observe it*, so delayed
sources are never given hindsight.
"""
from __future__ import annotations

import json
import time
from collections import defaultdict, deque

import numpy as np

from lab import curve
from lab.agents import DecisionAgent, ExitAgent, RiskAgent, default_agents
from lab.dataset import Token, _from_gecko, features_at

from .store import dumps


def now_ms() -> int:
    return int(time.time() * 1000)


class LiveEngine:
    def __init__(self, store, settings: dict, rules: list | None = None):
        self.store = store
        self.s = settings
        self.tokens: dict[str, Token] = {}
        self.rows: dict[str, list] = defaultdict(list)
        self.who: dict[str, list] = defaultdict(list)
        self.polls: dict[str, list] = defaultdict(list)
        self.create_sig: dict[str, str] = {}
        self.decided: set[str] = set()
        self.recent = deque(maxlen=300)          # recent tokens for the UI
        self.verdicts: dict[str, dict] = {}
        self.launch_times: deque = deque()
        self.positions: dict[str, dict] = {p["mint"]: p for p in store.open_positions()}
        # point-in-time wallet / creator history (same logic as dataset.build)
        self.creator_launches = defaultdict(int)
        self.creator_winners = defaultdict(int)
        self.wallet_wins = defaultdict(int)
        self.wallet_tokens = defaultdict(int)
        self.smart: set[str] = set()
        self.bots: set[str] = set()
        self.closing: deque = deque()
        self.rolled_t0 = 0          # tokens launched at/before this were already rolled into history
        self.replaying = False
        self.launch_hist: deque = deque()   # launch times, last 24 h (UI chart)
        self.set_rules(rules or [])
        self.counts = {"tokens": 0, "trades": 0, "decisions": 0, "buys": 0, "closed": 0}

    # ----------------------------------------------------------- config
    def set_rules(self, rules: list) -> None:
        parsed = []
        for r in rules:
            parts = []
            for c in r["rule"].split(" AND "):
                k, op, v = c.split(" ")
                parts.append((k, op, float(v)))
            parsed.append(parts)
        self.rules = parsed
        risk = RiskAgent(bankroll_sol=float(self.s.get("bankroll_sol", 1.0)),
                         per_trade=float(self.s.get("per_trade", 0.02)),
                         max_open=int(self.s.get("max_open", 5)),
                         daily_loss_limit=float(self.s.get("daily_loss_limit", 0.1)))
        self.decider = DecisionAgent(default_agents(parsed), threshold=float(self.s.get("threshold", 0.62)),
                                     require_strategy=bool(self.s.get("require_strategy", True)), risk=risk)
        self.exit = ExitAgent(tp=float(self.s.get("tp", 2.0)), sl=float(self.s.get("sl", 0.6)),
                              trail=float(self.s.get("trail", 0.3)), max_minutes=float(self.s.get("max_minutes", 10)))

    @property
    def decision_T(self) -> int:
        return int(self.s.get("decision_T", 60))

    # ----------------------------------------------------------- input
    def on_record(self, r: dict) -> None:
        k, m = r.get("_k"), r.get("mint")
        if not m:
            return
        if k == "create":
            self._create(r)
        elif k == "trade" and m in self.tokens:
            self._trade(m, r)
        elif k == "gpoll" and m in self.tokens:
            self.polls[m].append(r)
            rows, who, _ = _from_gecko(self.tokens[m], self.polls[m], self.create_sig.get(m, ""))
            self.rows[m], self.who[m] = rows, who
            self.counts["trades"] = sum(len(v) for v in self.rows.values())
            self._after_update(m, r["_t"])
        elif k == "migrate" and m in self.tokens:
            self.tokens[m].migrated_t = r["_t"]
            if m in self.positions:
                self._close(m, 1.0, "migrasyon (curve tamamlandı)", r["_t"])
        elif k == "meta" and m in self.tokens:
            self.tokens[m].meta = r

    def _create(self, r: dict) -> None:
        m = r["mint"]
        if m in self.tokens:
            return
        if self.replaying and int(r["_t"]) <= self.rolled_t0 and m not in self.positions:
            return
        t = Token(mint=m, t0=int(r["_t"]), creator=r.get("traderPublicKey") or "", name=str(r.get("name") or ""),
                  symbol=str(r.get("symbol") or ""), dev_sol=float(r.get("solAmount") or 0),
                  dev_tok=float(r.get("initialBuy") or 0), v_sol0=float(r.get("vSolInBondingCurve") or 30),
                  v_tok0=float(r.get("vTokensInBondingCurve") or curve.INITIAL_VIRTUAL_TOKENS))
        t.tr = np.zeros((0, 7))
        self.tokens[m] = t
        self.create_sig[m] = r.get("signature") or ""
        self.launch_times.append(t.t0)
        self.launch_hist.append(t.t0)
        if t.t0 > self.rolled_t0:
            self.closing.append(m)
        self.recent.appendleft(m)
        self.counts["tokens"] += 1

    def _trade(self, m: str, r: dict) -> None:
        if r.get("signature") and r.get("signature") == self.create_sig.get(m):
            return
        vs, vt = r.get("vSolInBondingCurve"), r.get("vTokensInBondingCurve")
        if vs is None or vt is None:
            return
        buy = r.get("txType") == "buy"
        nb = r.get("newTokenBalance")
        self.rows[m].append((int(r["_t"]), 1.0 if buy else 0.0, float(r.get("solAmount") or 0),
                             float(r.get("tokenAmount") or 0), float(vs), float(vt),
                             float(nb) if nb is not None else np.nan))
        self.who[m].append(r.get("traderPublicKey") or "")
        self.counts["trades"] += 1
        self._after_update(m, int(r["_t"]))

    # ----------------------------------------------------------- logic
    def _sync(self, m: str) -> Token:
        t = self.tokens[m]
        t.tr = np.asarray(self.rows[m], float).reshape(-1, 7)
        t.traders = self.who[m]
        return t

    def _ctx(self, now: int) -> dict:
        while self.launch_times and self.launch_times[0] < now - 600_000:
            self.launch_times.popleft()
        return dict(creator_launches=self.creator_launches, creator_winners=self.creator_winners,
                    smart_wallets=self.smart, bot_wallets=self.bots, launch_rate=len(self.launch_times))

    def _after_update(self, m: str, t_obs: int) -> None:
        tok = self._sync(m)
        if self.replaying:      # rebuilding state after a restart: no new decisions or fills
            return
        # exits first
        if m in self.positions and len(tok.tr):
            last = tok.tr[-1]
            pos = self.positions[m]
            f = features_at(tok, max(1.0, (t_obs - tok.t0) / 1000), self._ctx(t_obs))
            state = {"price": last[4] / last[5], "t": t_obs, "dev_sold_frac": f["dev_sold_frac"],
                     "sells_last30_share": f["sells_last30_share"], "progress": curve.progress(last[5])}
            frac, why = self.exit.decide(pos, state)
            if frac > 0:
                self._close(m, frac, why, t_obs)
            else:
                self.store.update_position(pos)
        # entry decision
        T = self.decision_T
        if m not in self.decided and t_obs >= tok.t0 + T * 1000:
            self.decided.add(m)
            age = (t_obs - tok.t0) / 1000
            f = features_at(tok, age, self._ctx(t_obs))   # everything we know NOW
            d = self.decider.decide(f)
            self.counts["decisions"] += 1
            v = {"t": t_obs, "buy": d.buy, "score": round(d.score, 3), "age_s": round(age),
                 "verdicts": [{"agent": x.agent, "score": round(x.score, 2), "veto": x.veto, "reasons": x.reasons}
                              for x in d.verdicts],
                 "mcap_sol": round(f["mcap_sol"], 2), "progress": round(f["progress"], 3),
                 "uniq_buyers": f["uniq_buyers"], "top10": round(f["top10_share"], 3)}
            v = json.loads(dumps(v))   # plain python types (numpy bools break the API)
            self.verdicts[m] = v
            self.store.add_decision(m, tok.symbol, v)
            if d.buy and m not in self.positions and len(self.positions) < int(self.s.get("max_open", 5)):
                self._open(m, d.size_sol, d.score, t_obs)

    def _state(self, m: str):
        t = self.tokens.get(m)
        if t is None:  # position restored after a restart but its token data is gone
            p = self.positions.get(m) or {}
            vt = curve.INITIAL_VIRTUAL_TOKENS
            return p.get("entry_price", 30 / vt) * vt, vt
        if len(t.tr):
            return t.tr[-1, 4], t.tr[-1, 5]
        return t.v_sol0, t.v_tok0

    def _open(self, m: str, size: float, score: float, t: int) -> None:
        vs, vt = self._state(m)
        fill = curve.buy(vs, vt, size)
        pos = {"mint": m, "symbol": self.tokens[m].symbol, "opened_ms": t, "size_sol": size,
               "tokens": fill.tokens, "tokens_left": fill.tokens, "entry_price": vs / vt,
               "peak": 1.0, "tp_done": False, "realized_sol": -size - 0.001, "score": score}
        self.positions[m] = pos
        self.decider.risk.open = len(self.positions)
        self.counts["buys"] += 1
        self.store.open_position(pos)

    def _close(self, m: str, frac: float, why: str, t: int) -> None:
        pos = self.positions.get(m)
        if not pos:
            return
        vs, vt = self._state(m)
        qty = pos["tokens_left"] * frac
        fill = curve.sell(vs, vt, qty)
        pos["tokens_left"] -= qty
        pos["realized_sol"] += fill.sol - 0.001
        pos.setdefault("events", []).append({"t": t, "frac": frac, "why": why, "sol": round(fill.sol, 6)})
        if pos["tokens_left"] <= pos["tokens"] * 1e-6 or frac >= 1:
            pos["closed_ms"], pos["reason"] = t, why
            self.positions.pop(m, None)
            self.decider.risk.open = len(self.positions)
            self.decider.risk.day_pnl += pos["realized_sol"]
            self.counts["closed"] += 1
            self.store.close_position(pos)
        else:
            self.store.update_position(pos)

    def tick(self) -> None:
        """Called every second: time stops, and roll finished tokens into history."""
        t = now_ms()
        for m in list(self.positions):
            pos = self.positions[m]
            if (t - pos["opened_ms"]) / 60_000 >= self.exit.max_minutes:
                self._close(m, 1.0, "süre doldu", t)
        horizon = 30 * 60_000
        while self.closing:
            m0 = self.closing[0]
            if m0 not in self.tokens:
                self.closing.popleft()
                continue
            if self.tokens[m0].t0 + horizon >= t:
                break
            m = self.closing.popleft()
            tok = self._sync(m)
            self.rolled_t0 = max(self.rolled_t0, tok.t0)
            win = tok.migrated_t is not None or (len(tok.tr) and curve.progress(tok.tr[:, 5].min()) >= 0.5)
            self.creator_launches[tok.creator] += 1
            if win:
                self.creator_winners[tok.creator] += 1
            for w in set(tok.traders):
                self.wallet_tokens[w] += 1
                if self.wallet_tokens[w] >= 50:
                    self.bots.add(w)
            if win:
                for w, row in zip(tok.traders, tok.tr):
                    if row[0] <= tok.t0 + 60_000 and row[1] == 1 and w != tok.creator:
                        self.wallet_wins[w] += 1
                        if self.wallet_wins[w] >= 2:
                            self.smart.add(w)
            if m not in self.positions:  # free memory
                for d in (self.rows, self.who, self.polls):
                    d.pop(m, None)
                self.tokens.pop(m, None)
                self.verdicts.pop(m, None)

    # ----------------------------------------------------------- persistence
    def state_dict(self) -> dict:
        return {"v": 1, "saved_ms": now_ms(), "rolled_t0": self.rolled_t0,
                "creator_launches": dict(self.creator_launches), "creator_winners": dict(self.creator_winners),
                "wallet_wins": dict(self.wallet_wins), "wallet_tokens": dict(self.wallet_tokens),
                "smart": sorted(self.smart), "bots": sorted(self.bots),
                "launch_hist": list(self.launch_hist)}

    def load_state(self, d: dict) -> None:
        if not d:
            return
        self.rolled_t0 = int(d.get("rolled_t0", 0))
        for k in ("creator_launches", "creator_winners", "wallet_wins", "wallet_tokens"):
            getattr(self, k).update(d.get(k) or {})
        self.smart, self.bots = set(d.get("smart") or []), set(d.get("bots") or [])
        cut = now_ms() - 86_400_000
        self.launch_hist = deque(x for x in d.get("launch_hist") or [] if x > cut)

    def replay(self, recs, decided: dict) -> int:
        """Rebuild live tokens from recent raw records after a restart. `decided` maps
        mint -> stored verdict, so tokens already judged are not judged again."""
        self.replaying = True
        hist = list(self.launch_hist)
        try:
            for r in recs:
                self.on_record(r)
        finally:
            self.replaying = False
        self.launch_hist = deque(sorted(set(hist) | set(self.launch_hist)))
        for m, v in decided.items():
            if m in self.tokens:
                self.decided.add(m)
                self.verdicts[m] = v
        return len(self.tokens)

    # ----------------------------------------------------------- views
    def token_detail(self, m: str) -> dict | None:
        t = self.tokens.get(m)
        if not t:
            return None
        tr = np.asarray(self.rows.get(m, []), float).reshape(-1, 7)
        series = [[int(t.t0), round(curve.mcap_sol(t.v_sol0, t.v_tok0), 2)]]
        series += [[int(r[0]), round(curve.mcap_sol(r[4], r[5]), 2)] for r in tr]
        who = self.who.get(m, [])
        tape = [{"t": int(r[0]), "buy": bool(r[1]), "sol": round(r[2], 4), "mcap": round(curve.mcap_sol(r[4], r[5]), 1),
                 "w": (who[i][:4] + "…" + who[i][-4:]) if i < len(who) and who[i] else "",
                 "dev": i < len(who) and who[i] == t.creator, "smart": i < len(who) and who[i] in self.smart,
                 "bot": i < len(who) and who[i] in self.bots}
                for i, r in list(enumerate(tr))[-60:]][::-1]
        buys = tr[tr[:, 1] == 1] if len(tr) else tr
        sells = tr[tr[:, 1] == 0] if len(tr) else tr
        meta = t.meta or {}
        vs, vt = self._state(m)
        return {"mint": m, "symbol": t.symbol, "name": t.name, "creator": t.creator, "t0": t.t0,
                "age_s": round((now_ms() - t.t0) / 1000), "mcap_sol": round(curve.mcap_sol(vs, vt), 2),
                "progress": round(curve.progress(vt), 4), "migrated": t.migrated_t is not None,
                "dev_sol": round(t.dev_sol, 3), "series": series, "tape": tape,
                "n_buys": int(len(buys)), "n_sells": int(len(sells)),
                "buy_sol": round(float(buys[:, 2].sum()) if len(buys) else 0, 3),
                "sell_sol": round(float(sells[:, 2].sum()) if len(sells) else 0, 3),
                "uniq": len(set(who)), "verdict": self.verdicts.get(m),
                "socials": {k: meta.get(k) for k in ("twitter", "telegram", "website") if meta.get(k)},
                "position": next((p for p in self.snapshot_positions() if p["mint"] == m), None)}

    def launches_per_min(self, minutes: int = 120) -> list:
        now = now_ms()
        while self.launch_hist and self.launch_hist[0] < now - 86_400_000:
            self.launch_hist.popleft()
        b = [0] * minutes
        for x in self.launch_hist:
            i = (now - x) // 60_000
            if i < minutes:
                b[minutes - 1 - i] += 1
        return b

    def snapshot_tokens(self, limit: int = 60) -> list[dict]:
        out = []
        for m in list(self.recent)[:limit]:
            t = self.tokens.get(m)
            if not t:
                continue
            vs, vt = self._state(m)
            out.append({"mint": m, "symbol": t.symbol, "name": t.name, "age_s": round((now_ms() - t.t0) / 1000),
                        "mcap_sol": round(curve.mcap_sol(vs, vt), 1), "progress": round(curve.progress(vt), 3),
                        "trades": len(self.rows.get(m, [])), "migrated": t.migrated_t is not None,
                        "verdict": self.verdicts.get(m), "open": m in self.positions})
        return out

    def snapshot_positions(self) -> list[dict]:
        out = []
        for m, p in self.positions.items():
            vs, vt = self._state(m)
            value = curve.sell(vs, vt, p["tokens_left"]).sol if p["tokens_left"] > 0 else 0
            out.append({**{k: v for k, v in p.items() if k != "events"},
                        "mult": round((vs / vt) / p["entry_price"], 3),
                        "unrealized_sol": round(p["realized_sol"] + value, 5)})
        return out


def load_rules(path) -> list:
    try:
        return json.loads(open(path, encoding="utf-8").read())
    except (OSError, ValueError):
        return []
