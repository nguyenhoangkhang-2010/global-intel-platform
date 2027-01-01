#!/usr/bin/env python3
"""Run every query of every dashboard through the live Grafana and report errors and empty panels.

    python scripts/check_dashboards.py [--grafana http://localhost:3001] [--only gip-flood]

Needs the stack up (docker compose up -d). It executes the SAME queries Grafana runs when someone
opens a dashboard, with the dashboard variables filled in from their own variable queries, so it
catches SQL errors, missing columns and panels that silently return nothing. Exit code 1 on any
error; empty panels are reported as warnings because an empty result can be the truth (no alerts).
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DASHBOARDS = ROOT / "grafana" / "dashboards"
SLOW_SECONDS = 2.0  # a panel slower than this makes the dashboard feel broken on open
# Panels that are allowed to be empty on a healthy system, with the reason.
MAY_BE_EMPTY = {
    "Wildfires (EONET)": "EONET stopped publishing",
    "Wildfires reported, 7 days": "EONET stopped publishing",
}


def post(base: str, auth: str, body: dict) -> dict:
    req = urllib.request.Request(f"{base}/api/ds/query", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", "Authorization": f"Basic {auth}"})
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code}: {exc.read().decode()[:300]}") from None


def run(base: str, auth: str, ds: dict, targets: list[dict], sql_by_ref: dict[str, str]) -> dict[str, tuple[int, str | None]]:
    now = int(time.time() * 1000)
    queries = [{**t, "datasource": ds, "rawSql": sql_by_ref[t["refId"]], "intervalMs": 3600000, "maxDataPoints": 500} for t in targets]
    out = post(base, auth, {"queries": queries, "from": str(now - 7 * 86400 * 1000), "to": str(now)})
    result = {}
    for ref, r in out["results"].items():
        rows = sum(len(f["data"]["values"][0]) if f["data"]["values"] else 0 for f in r.get("frames", []))
        result[ref] = (rows, r.get("error"))
    return result


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--grafana", default="http://localhost:3001")
    ap.add_argument("--only")
    args = ap.parse_args()
    auth = base64.b64encode(b"admin:admin").decode()
    errors = warnings = panels = 0
    for path in sorted(DASHBOARDS.glob("gip-*.json")):
        dash = json.loads(path.read_text(encoding="utf-8"))
        if args.only and dash["uid"] != args.only:
            continue
        values: dict[str, str] = {}
        for var in dash["templating"]["list"]:
            res = run(args.grafana, auth, var["datasource"], [{"refId": "A", "format": "table"}], {"A": var["query"]})
            frame = post(args.grafana, auth, {"queries": [{"refId": "A", "format": "table", "datasource": var["datasource"],
                                                           "rawSql": var["query"]}], "from": "now-1h", "to": "now"})
            vals = frame["results"]["A"]["frames"][0]["data"]["values"][0] if frame["results"]["A"].get("frames") else []
            chosen = (var.get("current", {}).get("value") if var.get("multi") else None) or vals[:3]
            if isinstance(chosen, str):
                chosen = [chosen]
            values[var["name"]] = ", ".join("'" + v + "'" for v in chosen)
            if not vals:
                print(f"  ERROR variable {var['name']} has no options")
                errors += 1
        print(f"{dash['uid']}")
        for p in dash["panels"]:
            if not any("rawSql" in t for t in p.get("targets", [])):
                continue  # text panels and Prometheus panels (the stack's own metrics) have no SQL to run
            panels += 1
            sql = {}
            for t in p["targets"]:
                q = t["rawSql"]
                for name, v in values.items():
                    q = q.replace(f"${name}", v)
                sql[t["refId"]] = q
            started = time.time()
            try:
                res = run(args.grafana, auth, p["datasource"], p["targets"], sql)
            except Exception as exc:  # noqa: BLE001 - report and continue
                print(f"  ERROR  {p['title']}: {exc}")
                errors += 1
                continue
            took = time.time() - started
            slow = f"  SLOW {took:.1f}s" if took > SLOW_SECONDS else ""
            for ref, (rows, err) in res.items():
                tag = f"{p['title']}" + (f" [{ref}]" if len(res) > 1 else "") + slow
                if err:
                    print(f"  ERROR  {tag}: {err[:200]}")
                    errors += 1
                elif rows == 0:
                    why = MAY_BE_EMPTY.get(p["title"]) or next((v for k, v in MAY_BE_EMPTY.items() if k in tag), None)
                    print(f"  {'empty ' if why else 'WARN  '} {tag}" + (f" ({why})" if why else " (no rows)"))
                    warnings += 0 if why else 1
                else:
                    print(f"  ok     {tag}: {rows} rows")
    print(f"\n{panels} panels checked: {errors} errors, {warnings} unexplained empty")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
