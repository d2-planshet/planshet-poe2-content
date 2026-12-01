"""Prices of WHITE (normal rarity) crafting bases on the official PoE 2 trade.

Runs on GitHub Actions (our own backend), so user machines do not hammer the trade API.
For each tracked base (tools/tracked_bases.json) and item-level bucket we run one trade2
search (rarity normal, not corrupted/mirrored, sorted by price asc, instant buyout first),
fetch the ~20 cheapest listings, convert prices to divine via the poe.ninja snapshot
(prices/<slug>.json) and compute a robust low / median after dropping bait and outliers.

Output: bases/<league-slug>.json =
  {"updated", "league", "source", "buckets", "bases": [{base, class, slot, ilvl_min, ilvl_max,
   min_div, low_div, median_div, count, listed, status, updated, trade_query, trade_url}]}
sorted by median_div desc (entries without a price at the end).

The run is resumable: existing entries are kept and the OLDEST (base, bucket) pairs are refreshed
first until the time budget (--budget-min) runs out. The file is rewritten every few results,
so a killed job still leaves usable partial data.

GGG trade limits (X-Rate-Limit-Ip, requests:window_s:ban_s, seen 2026):
  search 5:10:60,15:60:300,30:300:1800   -> sustained ~6 searches/min
  fetch  12:4:10,16:12:300,50:300:300    -> sustained ~10 fetches/min
The limiter keeps one request of headroom in every window, follows the server's headers
and stops the run (keeping partial data) on 429 with a long Retry-After or on 403 (blocked IP).

Usage:
  python tools/fetch_base_prices.py                      # auto league, 65 min budget
  python tools/fetch_base_prices.py --league "Runes of Aldur" --budget-min 10 --only "Grand Spear,Fine Belt"
  python tools/fetch_base_prices.py --build-list ../app/data/craft/craftdata.json   # regenerate the list
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UA = "PoE2Planshet-backend/1.0 (+https://github.com/d2-planshet/planshet-poe2-content)"
API = "https://www.pathofexile.com/api/trade2"
SITE = "https://www.pathofexile.com/trade2/search/poe2"
NINJA_INDEX = "https://poe.ninja/poe2/api/data/index-state"
NINJA = "https://poe.ninja/poe2/api/economy/exchange/current/overview?league={league}&type={type}"
SNAPSHOT = "https://raw.githubusercontent.com/d2-planshet/planshet-poe2-content/main/prices/{slug}.json"

ROOT = Path(__file__).resolve().parent.parent
LIST_FILE = Path(__file__).resolve().parent / "tracked_bases.json"
OUT = ROOT / "bases"

# (ilvl_min, ilvl_max): 82+ = every top mod tier can roll; 75-81 = cheaper "almost" bases.
BUCKETS = [(82, None), (75, 81)]
FETCH_N = 20          # cheapest listings to look at (2 fetch calls)
MIN_SECURABLE = 5     # fewer instant-buyout listings than this -> also search "available"
SAVE_EVERY = 5

# ---------------------------------------------------------------- base list

SLOT_OF = {"Helmet": "helmet", "Body Armour": "body_armour", "Gloves": "gloves", "Boots": "boots",
           "Amulet": "amulet", "Ring": "ring", "Belt": "belt", "Jewel": "jewel",
           "Shield": "offhand", "Buckler": "offhand", "Focus": "offhand", "Quiver": "offhand"}
ARMOUR = {"Helmet", "Body Armour", "Gloves", "Boots", "Shield", "Buckler"}
ALL_OF = {"Ring", "Amulet", "Belt", "Jewel"}
TOP_K = {"Focus": 2, "Quiver": 2}          # other weapon classes: WEAPON_TOP
WEAPON_TOP = 2
# level-1 bases that exist only as uniques (no white drops)
UNIQUE_ONLY = {"Ring", "Dusk Ring", "Gloam Ring", "Penumbra Ring", "Tenebrous Ring", "Dusk Amulet",
               "Gloam Amulet", "Penumbra Amulet", "Tenebrous Amulet", "Twisted Amulet", "Distorted Amulet"}
DEF_TAGS = ("str_dex_int_armour", "str_dex_armour", "str_int_armour", "dex_int_armour",
            "str_armour", "dex_armour", "int_armour")


def build_list(craftdata: Path) -> list[dict]:
    """Rule: armour slots (helmet/body/gloves/boots/shield/buckler) -> highest-drop-level base of
    every defence type (ties kept); rings/amulets/belts/jewels -> all (minus unique-only bases);
    focus/quiver -> top 2 by drop level; every weapon class -> top 2 by drop level."""
    d = json.loads(craftdata.read_text(encoding="utf-8"))
    classes = d.get("classes", {})
    by_cls: dict[str, list[dict]] = collections.defaultdict(list)
    for b in d["bases"].values():
        if "not_for_sale" in b["tags"] and b["class"] != "Jewel" or "demigods" in b["tags"]:
            continue
        if b["name"] in UNIQUE_ONLY:
            continue
        by_cls[b["class"]].append(b)
    out, seen = [], set()

    def add(b):
        key = (b["name"], b["class"])
        if key in seen:
            return
        seen.add(key)
        slot = SLOT_OF.get(b["class"]) or (classes.get(b["class"]) or {}).get("slot") or "other"
        out.append({"base": b["name"], "class": b["class"], "slot": slot, "drop_level": b["drop_level"]})

    for cls, bs in sorted(by_cls.items()):
        bs.sort(key=lambda b: (-b["drop_level"], b["name"]))
        if cls in ARMOUR:
            for tag in DEF_TAGS:
                grp = [b for b in bs if tag in b["tags"]]
                if grp:
                    top = grp[0]["drop_level"]
                    for b in grp:
                        if b["drop_level"] == top:
                            add(b)
        elif cls in ALL_OF:
            for b in bs:
                add(b)
        else:
            k = TOP_K.get(cls, WEAPON_TOP)
            names = []
            for b in bs:
                if b["name"] not in names:
                    names.append(b["name"])
                    add(b)
                if len(names) >= k:
                    break
    return out


# ---------------------------------------------------------------- rate limiter

class Stop(Exception):
    """Stop the whole run (rate-limit ban, blocked IP, out of time). Partial data is kept."""


class Limiter:
    DEFAULT = {"search": [(5, 10), (15, 60), (30, 300)], "fetch": [(12, 4), (16, 12), (50, 300)]}

    def __init__(self):
        self.rules = {k: list(v) for k, v in self.DEFAULT.items()}
        self.sent: dict[str, collections.deque] = collections.defaultdict(lambda: collections.deque(maxlen=400))
        self.blocked_until: dict[str, float] = {}
        self.seen: dict[str, dict] = {}
        self.waited = collections.Counter()
        self.long_waits = 0
        self.slow = 1.0  # --slow: stretch the even pacing (1.0 = exactly the documented sustained rate)

    def wait_time(self, kind: str) -> float:
        now = time.time()
        wait = max(0.0, self.blocked_until.get(kind, 0) - now)
        q = self.sent[kind]
        for mx, period in self.rules.get(kind, []):
            recent = [t for t in q if now - t < period]
            if mx > 1 and len(recent) >= mx - 1:  # keep 1 request of headroom
                wait = max(wait, period - (now - recent[-(mx - 1)]) + 0.5)
        # smooth pacing instead of bursts: at most (mx-1) requests per window, spread evenly
        pace = max((period / (mx - 1) for mx, period in self.rules.get(kind, []) if mx > 1), default=0)
        if q:
            wait = max(wait, q[-1] + pace * self.slow - now)
        return wait

    def before(self, kind: str, deadline: float) -> None:
        w = self.wait_time(kind)
        if time.time() + w > deadline:
            raise Stop(f"time budget: next {kind} needs {w:.0f}s wait")
        if w > 0:
            self.waited[kind] += w
            time.sleep(w)
        self.sent[kind].append(time.time())

    def after(self, kind: str, headers) -> None:
        rules_h, state_h = headers.get("X-Rate-Limit-Ip"), headers.get("X-Rate-Limit-Ip-State")
        if not rules_h:
            return
        self.seen[kind] = {"policy": headers.get("X-Rate-Limit-Policy"), "rules": rules_h, "state": state_h}
        try:
            rules = [tuple(int(x) for x in r.split(":")) for r in rules_h.split(",")]
            state = [tuple(int(x) for x in r.split(":")) for r in (state_h or "").split(",") if r]
        except ValueError:
            return
        self.rules[kind] = [(mx, period) for mx, period, _ in rules if period <= 3600]
        now = time.time()
        for (mx, period, _ban), (hits, _, restricted) in zip(rules, state):
            if period > 3600 and restricted == 0 and hits >= mx - max(5, mx // 50):
                # long quota (e.g. 600 searches / 6 h): stop well before it, never wait it out
                raise Stop(f"{kind} quota {hits}/{mx} per {period // 3600} h nearly used")
            if restricted > 0:
                self.blocked_until[kind] = max(self.blocked_until.get(kind, 0), now + restricted)
            elif hits >= mx and period <= 3600:
                # the server counts more than we do: wait the window out
                self.blocked_until[kind] = max(self.blocked_until.get(kind, 0), now + period / 2)


LIMITER = Limiter()


def request(kind: str, url: str, data: dict | None, deadline: float) -> dict:
    body = json.dumps(data).encode() if data is not None else None
    for attempt in range(3):
        LIMITER.before(kind, deadline)
        req = urllib.request.Request(url, data=body, headers={
            "User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                LIMITER.after(kind, r.headers)
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            LIMITER.after(kind, e.headers)
            if e.code == 429:
                try:
                    wait = float(e.headers.get("Retry-After", "60"))
                except ValueError:
                    wait = 60.0
                LIMITER.blocked_until[kind] = time.time() + wait
                print(f"  429 on {kind}, Retry-After {wait:.0f}s, rules {e.headers.get('X-Rate-Limit-Ip')}, "
                      f"state {e.headers.get('X-Rate-Limit-Ip-State')}, server {e.headers.get('Server')}, "
                      f"cf-ray {'yes' if e.headers.get('CF-RAY') else 'no'}", flush=True)
                if wait > 120:
                    # one long penalty per run is tolerated if the budget allows; a second one stops the run
                    LIMITER.long_waits += 1
                    if LIMITER.long_waits > 1 or time.time() + wait + 300 > deadline:
                        raise Stop(f"rate limited for {wait:.0f}s") from e
                continue
            if e.code in (401, 403):
                raise Stop(f"trade API refused us (HTTP {e.code}) - IP blocked or login required") from e
            if e.code >= 500 and attempt < 2:
                time.sleep(10)
                continue
            try:
                msg = json.loads(e.read().decode()).get("error", {}).get("message", "")
            except Exception:  # noqa: BLE001
                msg = ""
            raise RuntimeError(f"HTTP {e.code}: {msg}") from e
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < 2:
                time.sleep(10)
                continue
            raise RuntimeError(f"network: {e}") from e
    raise RuntimeError("no answer")


# ---------------------------------------------------------------- statistics (same as app/core/pricecheck.py)

BAIT_GAP, BAIT_SHARE, IQR_K, MIN_LOG_IQR = 3.0, 0.25, 1.5, math.log(1.25)


def quantile(v: list[float], q: float) -> float:
    pos = (len(v) - 1) * q
    lo = math.floor(pos)
    hi = min(lo + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (pos - lo)


def remove_outliers(values: list[float]) -> tuple[list[float], list[float], list[float]]:
    v = sorted(x for x in values if x and x > 0)
    if len(v) < 4:
        return v, [], []
    low: list[float] = []
    best_i, best_gap = -1, BAIT_GAP
    for i in range(max(1, int(len(v) * BAIT_SHARE))):
        gap = v[i + 1] / v[i]
        if gap >= best_gap:
            best_i, best_gap = i, gap
    if best_i >= 0:
        low, v = v[:best_i + 1], v[best_i + 1:]
    high: list[float] = []
    if len(v) >= 4:
        logs = [math.log(x) for x in v]
        q1, q3 = quantile(logs, 0.25), quantile(logs, 0.75)
        iqr = max(q3 - q1, MIN_LOG_IQR)
        lo_f, hi_f = q1 - IQR_K * iqr, q3 + IQR_K * iqr
        low += [x for x in v if math.log(x) < lo_f]
        high = [x for x in v if math.log(x) > hi_f]
        v = [x for x in v if lo_f <= math.log(x) <= hi_f]
    return v, sorted(low), high


# ---------------------------------------------------------------- currency -> divine

def get_json(url: str, timeout: int = 30) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


class Rates:
    """divine value of trade currency ids, from our poe.ninja snapshot."""

    def __init__(self, league: str):
        self.div: dict[str, float] = {"divine": 1.0}
        self.source = None
        data = None
        local = ROOT / "prices" / f"{slug(league)}.json"
        try:
            data = json.loads(local.read_text(encoding="utf-8"))["data"]
            self.source = "local snapshot"
        except (OSError, ValueError, KeyError):
            try:
                data = get_json(SNAPSHOT.format(slug=slug(league)))["data"]
                self.source = "github snapshot"
            except Exception:  # noqa: BLE001
                try:
                    data = {"Currency": get_json(NINJA.format(league=urllib.parse.quote(league), type="Currency"))}
                    self.source = "poe.ninja"
                except Exception as e:  # noqa: BLE001
                    raise SystemExit(f"no currency rates for {league}: {e}")
        for ov in data.values():
            for ln in ov.get("lines", []):
                if ln.get("primaryValue"):
                    self.div.setdefault(ln["id"], float(ln["primaryValue"]))
        core = (data.get("Currency") or {}).get("core", {}).get("rates", {})
        for cur in ("exalted", "chaos"):
            if core.get(cur):
                self.div[cur] = 1.0 / float(core[cur])
        self.ex_per_div = float(core.get("exalted") or 0) or None

    def to_div(self, amount, currency) -> float | None:
        if not amount or amount <= 0 or not currency:
            return None
        r = self.div.get(currency)
        return amount * r if r else None


# ---------------------------------------------------------------- league

def pick_league() -> str:
    """Current softcore trade league: non-Standard, non-HC, non-SSF; poe.ninja 'indexed' wins."""
    try:
        trade = [lg["id"] for lg in get_json(f"{API}/data/leagues")["result"]
                 if lg.get("realm", "poe2") == "poe2"]
    except Exception as e:  # noqa: BLE001  (429/403 here: fall back to poe.ninja's league list)
        print(f"trade leagues unavailable ({e}); using poe.ninja league list", flush=True)
        trade = [lg["name"] for lg in get_json(NINJA_INDEX).get("economyLeagues", []) if not lg.get("hardcore")]
    cands = [lg for lg in trade if lg not in ("Standard", "Hardcore") and not lg.startswith(("HC ", "SSF "))
             and "hardcore" not in lg.lower() and "ruthless" not in lg.lower()]
    if not cands:
        raise SystemExit("no softcore league on trade2")
    try:
        ninja = {lg["name"]: lg for lg in get_json(NINJA_INDEX).get("economyLeagues", [])}
        indexed = [lg for lg in cands if (ninja.get(lg) or {}).get("indexed")]
        if indexed:
            return indexed[0]
    except Exception:  # noqa: BLE001
        pass
    return cands[0]


# ---------------------------------------------------------------- one base

def make_query(base: str, ilvl_min: int, ilvl_max: int | None, status: str) -> dict:
    ilvl = {"min": ilvl_min}
    if ilvl_max:
        ilvl["max"] = ilvl_max
    return {"query": {
        "status": {"option": status},
        "type": base,
        "filters": {
            "type_filters": {"filters": {"rarity": {"option": "normal"}, "ilvl": ilvl}},
            "misc_filters": {"filters": {"corrupted": {"option": "false"}, "mirrored": {"option": "false"}}},
            "trade_filters": {"filters": {"collapse": {"option": "true"}}},
        }},
        "sort": {"price": "asc"}}


def price_base(entry: dict, bucket: tuple, league: str, rates: Rates, deadline: float) -> dict:
    lo, hi = bucket
    lg = urllib.parse.quote(league)
    res = None
    for status in ("securable", "available"):
        q = make_query(entry["base"], lo, hi, status)
        d = request("search", f"{API}/search/poe2/{lg}", q, deadline)
        total = int(d.get("total") or 0)
        cur = {"q": q, "sid": d.get("id"), "ids": d.get("result") or [], "total": total, "status": status,
               "inexact": bool(d.get("inexact"))}
        if res is None or total > res["total"]:
            res = cur
        if total >= MIN_SECURABLE:
            break
    out = {"base": entry["base"], "class": entry["class"], "slot": entry["slot"], "ilvl_min": lo, "ilvl_max": hi,
           "min_div": None, "low_div": None, "median_div": None, "count": 0, "listed": res["total"],
           "status": res["status"], "updated": now_iso(), "trade_query": res["q"],
           "trade_url": f"{SITE}/{lg}/{res['sid']}" if res["sid"] else None}
    ids = res["ids"][:FETCH_N]
    if not ids:
        return out
    listings = []
    for i in range(0, len(ids), 10):
        d = request("fetch", f"{API}/fetch/{','.join(ids[i:i + 10])}?query={urllib.parse.quote(res['sid'])}",
                    None, deadline)
        listings += [r for r in d.get("result", []) if r]
    divs, socketed, quality, unknown = [], 0, 0, set()
    for r in listings:
        pr = (r.get("listing") or {}).get("price") or {}
        v = rates.to_div(pr.get("amount"), pr.get("currency"))
        if v is None:
            if pr.get("currency"):
                unknown.add(pr["currency"])
            continue
        divs.append(v)
        it = r.get("item") or {}
        socketed += bool(it.get("sockets"))
        quality += any(p.get("name") == "[Quality]" or "Quality" in str(p.get("name"))
                       for p in it.get("properties") or [])
    kept, low_out, high_out = remove_outliers(divs)
    if kept:
        out.update(min_div=rnd(kept[0]), low_div=rnd(quantile(kept, 0.25)), median_div=rnd(quantile(kept, 0.5)),
                   count=len(kept))
    out["fetched"] = len(listings)
    out["dropped"] = len(low_out) + len(high_out)
    if socketed:
        out["socketed"] = socketed
    if quality:
        out["with_quality"] = quality
    if unknown:
        out["unknown_currency"] = sorted(unknown)
    return out


def rnd(x: float) -> float:
    if x >= 10:
        return round(x, 1)
    return float(f"{x:.3g}")


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- run

def save(path: Path, league: str, entries: dict, rates: Rates) -> None:
    bases = sorted(entries.values(), key=lambda e: (e.get("median_div") is None, -(e.get("median_div") or 0),
                                                    e["base"], -e["ilvl_min"]))
    doc = {"updated": now_iso(), "league": league, "source": "pathofexile.com trade2 (normal rarity, cheapest listings)",
           "rates": rates.source, "buckets": [{"ilvl_min": a, "ilvl_max": b} for a, b in BUCKETS], "bases": bases}
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--league")
    ap.add_argument("--budget-min", type=float, default=65.0)
    ap.add_argument("--only", help="comma separated base names (test runs)")
    ap.add_argument("--buckets", help="e.g. 82 or 82,75 (default: all)")
    ap.add_argument("--out", help="output file (default bases/<slug>.json)")
    ap.add_argument("--build-list", metavar="CRAFTDATA", help="regenerate tools/tracked_bases.json and exit")
    ap.add_argument("--slow", type=float, default=1.0, help="pacing multiplier (2 = half speed)")
    ap.add_argument("--strict", action="store_true", help="exit 1 when the trade API refuses us")
    a = ap.parse_args()

    if a.build_list:
        lst = build_list(Path(a.build_list))
        LIST_FILE.write_text(json.dumps({"rule": build_list.__doc__.strip(), "bases": lst}, ensure_ascii=False,
                                        indent=1), encoding="utf-8")
        print(f"{len(lst)} bases -> {LIST_FILE}")
        print(collections.Counter(b["slot"] for b in lst))
        return 0

    LIMITER.slow = max(1.0, a.slow)
    t0 = time.time()
    deadline = t0 + a.budget_min * 60
    tracked = json.loads(LIST_FILE.read_text(encoding="utf-8"))["bases"]
    if a.only:
        want = {s.strip().lower() for s in a.only.split(",")}
        tracked = [b for b in tracked if b["base"].lower() in want]
    buckets = BUCKETS
    if a.buckets:
        mins = {int(x) for x in a.buckets.split(",")}
        buckets = [b for b in BUCKETS if b[0] in mins]

    try:
        league = a.league or pick_league()
    except Exception as e:  # noqa: BLE001
        print(f"::warning::cannot read trade leagues: {e}")
        return 1 if a.strict else 0
    rates = Rates(league)
    print(f"league {league}; rates from {rates.source}; {len(tracked)} bases x {len(buckets)} buckets; "
          f"budget {a.budget_min:.0f} min", flush=True)

    path = Path(a.out) if a.out else OUT / f"{slug(league)}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    entries: dict[tuple, dict] = {}
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
        if old.get("league") == league:
            for e in old.get("bases", []):
                entries[(e["base"], e["class"], e["ilvl_min"])] = e
    except (OSError, ValueError):
        pass
    # drop entries that are no longer tracked
    keys_tracked = {(b["base"], b["class"], lo) for b in json.loads(LIST_FILE.read_text(encoding="utf-8"))["bases"]
                    for lo, _ in BUCKETS}
    entries = {k: v for k, v in entries.items() if k in keys_tracked}

    # job order: never priced first, then oldest; the 82+ bucket before 75-81 on ties
    # внутри одной «давности» чередуем слоты (шлем, кольцо, оружие…), чтобы рейтинг сразу был разнообразным
    order_in_slot, seen = {}, {}
    for b in tracked:
        s_ = b.get("slot", "")
        order_in_slot[(b["base"], b["class"])] = seen.get(s_, 0)
        seen[s_] = seen.get(s_, 0) + 1
    jobs = [(b, bk) for b in tracked for bk in buckets]
    jobs.sort(key=lambda j: (entries.get((j[0]["base"], j[0]["class"], j[1][0]), {}).get("updated", ""),
                             -j[1][0], order_in_slot.get((j[0]["base"], j[0]["class"]), 0), j[0].get("slot", "")))
    done, errors, stopped = 0, 0, None
    for b, bk in jobs:
        key = (b["base"], b["class"], bk[0])
        try:
            e = price_base(b, bk, league, rates, deadline)
        except Stop as s:
            stopped = str(s)
            break
        except Exception as ex:  # noqa: BLE001
            errors += 1
            print(f"  {b['base']} ilvl{bk[0]}+: ERROR {ex}", flush=True)
            if errors >= 10 and done == 0:
                stopped = "too many errors"
                break
            continue
        entries[key] = e
        done += 1
        md = e["median_div"]
        label = f"ilvl {bk[0]}+" if bk[1] is None else f"ilvl {bk[0]}-{bk[1]}"
        price = "-" if md is None else f"{e['low_div']}..{md} div"
        print(f"[{(time.time() - t0) / 60:5.1f}m] {b['base']:<24} {label:<10} {price:<22}"
              f"(used {e['count']}/{e.get('fetched', 0)}, listed {e['listed']}, {e['status']})", flush=True)
        if done % SAVE_EVERY == 0:
            save(path, league, entries, rates)
    if entries:
        save(path, league, entries, rates)
    mins = (time.time() - t0) / 60
    print(f"refreshed {done}/{len(jobs)} in {mins:.1f} min, errors {errors}, "
          f"waited search {LIMITER.waited['search']:.0f}s fetch {LIMITER.waited['fetch']:.0f}s; "
          f"limits seen {json.dumps(LIMITER.seen)}", flush=True)
    if stopped:
        print(f"::warning::stopped early: {stopped}", flush=True)
        if a.strict and done == 0:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
