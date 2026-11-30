"""Snapshot of PoE 2 currency exchange prices for the PoE2 Planshet app.

Runs on GitHub Actions (our own backend), so user machines never call poe.ninja directly,
as poe.ninja's API docs ask for desktop apps. Data: poe.ninja exchange overview.
Output: prices/<league-slug>.json = {"league", "updated", "source", "data": {type: overview}}.
"""
import datetime as dt
import json
import re
import time
import urllib.parse
import urllib.request
from pathlib import Path

UA = "PoE2Planshet-backend/1.0 (+https://github.com/d2-planshet/planshet-poe2-content)"
NINJA = "https://poe.ninja/poe2/api/economy/exchange/current/overview?league={league}&type={type}"
INDEX = "https://poe.ninja/poe2/api/data/index-state"
TYPES = ["Currency", "Fragments", "Runes", "Essences", "SoulCores", "Ritual", "Expedition", "Delirium",
         "Breach", "Abyss", "UncutGems", "LineageSupportGems", "Idols"]
OUT = Path(__file__).resolve().parent.parent / "prices"


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def main():
    leagues = [lg["name"] for lg in get(INDEX).get("economyLeagues", [])]
    OUT.mkdir(exist_ok=True)
    index = []
    for lg in leagues:
        data = {}
        for t in TYPES:
            try:
                data[t] = get(NINJA.format(league=urllib.parse.quote(lg), type=t))
            except Exception as e:  # noqa: BLE001
                print(f"{lg}/{t}: {e}")
            time.sleep(1)  # бережно к poe.ninja
        if "Currency" not in data:
            continue
        snap = {"league": lg, "updated": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                "source": "poe.ninja exchange", "data": data}
        (OUT / f"{slug(lg)}.json").write_text(json.dumps(snap, separators=(",", ":")), encoding="utf-8")
        index.append({"league": lg, "file": f"{slug(lg)}.json"})
        print(f"{lg}: {sum(len(v.get('lines', [])) for v in data.values())} items")
    (OUT / "index.json").write_text(json.dumps({"updated": dt.datetime.now(dt.timezone.utc).isoformat(
        timespec="seconds"), "leagues": index}, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
