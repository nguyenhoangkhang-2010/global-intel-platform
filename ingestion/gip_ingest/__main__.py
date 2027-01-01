"""CLI:  python -m gip_ingest live
        python -m gip_ingest backfill --sources weather,air,flood,quake --days 30 --cities 10
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import time
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Callable, Iterable

from . import cities as city_list
from . import contracts, disasters, noaa_tides, scheduler, sources, ukea, usgs_water
from .common import TOPICS, City, Http, KafkaOut, load_cities, now_ms

log = logging.getLogger("gip")


# --------------------------------------------------------------------------- live
def _emit(out: KafkaOut, topic: str, records: Iterable[sources.Record]) -> int:
    n = 0
    for key, rec, ts in records:
        rec["_ingested_at"] = now_ms()
        out.send(topic, key, rec, ts)
        n += 1
    return n


# The sources that are asked per city: a change of the list is fetched from them at once.
CITY_SOURCES = ("weather", "air", "flood")
CITY_CHANGE_GAP_S = 15          # a burst of changes is one round of requests, not one each


def run_live() -> None:
    http, out = Http(), KafkaOut()
    feed = city_list.open_feed()
    configured = load_cities()

    def cities() -> list[City]:
        return feed.current() if feed else configured

    interval = {
        "weather": int(os.environ.get("GIP_INTERVAL_WEATHER", 900)),
        "air": int(os.environ.get("GIP_INTERVAL_AIR", 1800)),
        "flood": int(os.environ.get("GIP_INTERVAL_FLOOD", 3600)),
        "quake": int(os.environ.get("GIP_INTERVAL_QUAKE", 60)),
        "traffic": int(os.environ.get("GIP_INTERVAL_TRAFFIC", 300)),
        "river_level": int(os.environ.get("GIP_INTERVAL_RIVER_LEVEL", 900)),
        "flood_warning": int(os.environ.get("GIP_INTERVAL_FLOOD_WARNING", 300)),
        "usgs_water": int(os.environ.get("GIP_INTERVAL_USGS_WATER", 900)),
        "tide_level": int(os.environ.get("GIP_INTERVAL_TIDE_LEVEL", 360)),
        "gdacs": int(os.environ.get("GIP_INTERVAL_GDACS", 1800)),
        "eonet": int(os.environ.get("GIP_INTERVAL_EONET", 900)),
    }
    gauges = ukea.GaugeCache(http)
    warning_areas: dict = {}
    usgs_sites = usgs_water.load_sites()
    usgs_reference = usgs_water.ReferenceCache(http, usgs_sites)
    tide_stations = noaa_tides.load_stations()
    tide_ranges = noaa_tides.TidalRanges(http)
    fetch: dict[str, Callable[[], Iterable[sources.Record]]] = {
        "weather": lambda: sources.weather_live(http, cities()),
        "air": lambda: sources.air_live(http, cities()),
        "flood": lambda: sources.flood_live(http, cities()),
        "quake": lambda: sources.quake_live(http, "all_hour"),
        "traffic": lambda: sources.traffic_live(http),
        "river_level": lambda: ukea.river_levels_live(http, gauges.get()),
        "flood_warning": lambda: ukea.flood_warnings_live(http, warning_areas),
        "usgs_water": lambda: usgs_water.water_live(http, usgs_sites, usgs_reference.get()),
        "tide_level": lambda: noaa_tides.tides_live(http, tide_stations, tide_ranges),
        "gdacs": lambda: disasters.gdacs_live(http),
        "eonet": lambda: disasters.eonet_live(http, now_ms()),
    }
    # Warm start: the last 24h of earthquakes, so a fresh stack has hazard data immediately.
    log.info("warm start: %d quakes", _emit(out, TOPICS["quake"], sources.quake_live(http, "all_day")))

    sched = scheduler.Scheduler(interval)

    def poll(name: str) -> None:
        try:
            n = _emit(out, TOPICS[name], fetch[name]())
            log.info("%-13s -> %-18s %5d records", name, TOPICS[name], n)
        except Exception:  # noqa: BLE001 - one flaky source must not stop the others
            log.exception("%s poll failed; retrying in %ds", name, min(interval[name], 60))
            sched.failed(name, time.time())

    # Each source polls in its own thread: GDACS can take minutes and must not delay the others.
    # A source that is still running is never started twice.
    running: dict[str, Future] = {}
    log.info("live ingestion for %d cities, intervals=%s", len(cities()), interval)
    if feed:
        feed.follow()
    last_change = 0.0
    with ThreadPoolExecutor(max_workers=len(interval), thread_name_prefix="poll") as pool:
        while True:
            now = time.time()
            if feed and feed.changed.is_set() and now - last_change >= CITY_CHANGE_GAP_S:
                feed.changed.clear()
                last_change = now
                for name in CITY_SOURCES:
                    sched.request(name)
            busy = {name for name, fut in running.items() if not fut.done()}
            for name in sched.due(now, busy):
                sched.started(name, now)
                running[name] = pool.submit(poll, name)
            out.flush(timeout=10)
            time.sleep(1)


# --------------------------------------------------------------------------- backfill
def run_backfill(args: argparse.Namespace) -> None:
    http, out = Http(), KafkaOut(args.bootstrap)
    feed = city_list.open_feed()
    cities = city_list.select(feed.current() if feed else load_cities(), args.city, args.cities)
    wanted = [s.strip() for s in args.sources.split(",") if s.strip()]
    gauges = ukea.GaugeCache(http) if "river_level" in wanted else None
    usgs_sites = usgs_water.load_sites() if "usgs_water" in wanted else []
    usgs_reference = usgs_water.ReferenceCache(http, usgs_sites)
    tide_stations = noaa_tides.load_stations() if "tide_level" in wanted else []
    tide_ranges = noaa_tides.TidalRanges(http)

    today = dt.date.today()
    end = dt.date.fromisoformat(args.end) if args.end else today - dt.timedelta(days=1)
    start = dt.date.fromisoformat(args.start) if args.start else end - dt.timedelta(days=args.days - 1)
    log.info("backfill %s .. %s | %d cities | sources=%s", start, end, len(cities), wanted)

    started, total = time.time(), 0
    incomplete: list[str] = []  # windows where a source could not be fully loaded
    cursor = start
    while cursor <= end:
        win_end = min(cursor + dt.timedelta(days=args.window_days - 1), end)
        for name in wanted:
            w_end = win_end
            if name == "weather":  # the ERA5 archive lags real time by ~5 days
                w_end = min(win_end, today - dt.timedelta(days=6))
                if cursor > w_end:
                    log.warning("weather: %s is newer than the archive; skipped", cursor)
                    continue
            if name == "weather":
                recs = list(sources.weather_history(http, cities, cursor, w_end))
            elif name == "air":
                recs = list(sources.air_history(http, cities, cursor, w_end))
            elif name == "flood":
                recs = list(sources.flood_history(http, cities, cursor, w_end))
            elif name == "quake":
                recs = list(sources.quake_history(http, cursor, w_end))
            elif name == "river_level":  # the EA API keeps only ~30 days of readings
                recs = list(ukea.river_levels_history(http, gauges.get(), cursor, w_end))
            elif name == "usgs_water":  # NWIS serves up to 120 days per request
                recs = list(usgs_water.water_history(http, usgs_sites, usgs_reference.get(), cursor, w_end))
            elif name == "tide_level":  # NOAA allows at most 31 days of 6-minute data per request
                recs = list(noaa_tides.tides_history(http, tide_stations, tide_ranges, cursor, w_end))
            elif name == "gdacs":  # 100 events per page, slow server: expect minutes per window
                failed_types: list[str] = []
                recs = list(disasters.gdacs_history(http, cursor, w_end, failures=failed_types))
                if failed_types:
                    incomplete.append(f"gdacs {cursor}..{w_end}: {','.join(failed_types)}")
            elif name == "eonet":
                recs = list(disasters.eonet_history(http, cursor, w_end))
            else:
                raise SystemExit(
                    f"unknown source {name!r} (weather, air, flood, quake, river_level, usgs_water, "
                    "tide_level, gdacs, eonet)")
            # Emit in event-time order across ALL cities, so consumers see realistic ordering.
            recs.sort(key=lambda r: r[2] or 0)
            total += _emit(out, TOPICS[name], recs)
            log.info("%s..%s %-7s %8d records sent (total %d, %.0f rec/s)",
                     cursor, w_end, name, len(recs), total, total / max(time.time() - started, 1e-9))
        out.flush()
        cursor = win_end + dt.timedelta(days=1)

    out.flush()
    log.info("backfill done: %d records in %.1fs (failed=%d, broke their contract=%d)", total,
             time.time() - started, out.failed, out.rejected)
    if incomplete:
        # What was fetched is already in Kafka. Re-running is safe (idempotent) and fills the gaps.
        raise SystemExit("backfill INCOMPLETE, re-run to fill the gaps: " + "; ".join(incomplete))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    ap = argparse.ArgumentParser(prog="gip_ingest")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("live", help="poll all sources forever")

    bf = sub.add_parser("backfill", help="load real historical data into the raw topics")
    bf.add_argument("--sources", default="weather,air,flood,quake")
    bf.add_argument("--days", type=int, default=30)
    bf.add_argument("--start", help="YYYY-MM-DD (overrides --days)")
    bf.add_argument("--end", help="YYYY-MM-DD (default: yesterday)")
    bf.add_argument("--cities", type=int, default=None, help="use the first N configured cities")
    bf.add_argument("--city", action="append", help="only this city, by id (repeatable)")
    bf.add_argument("--window-days", type=int, default=30)
    bf.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"))

    sc = sub.add_parser("schemas", help="data contracts: register, check or validate (see contracts.py)")
    sc.add_argument("action", choices=["register", "check", "validate"])
    sc.add_argument("--dir", help="schema directory (default: GIP_SCHEMAS or ./schemas)")
    sc.add_argument("--url", help="schema registry (default: SCHEMA_REGISTRY_URL)")
    sc.add_argument("--topic", action="append", default=[], help="only this topic (repeatable)")
    sc.add_argument("--limit", type=int, default=0, help="validate: only the last N messages per partition")

    args = ap.parse_args()
    if args.cmd == "schemas":
        raise SystemExit(contracts.run(args.action, args.dir, args.url, args.topic, args.limit))
    run_live() if args.cmd == "live" else run_backfill(args)


if __name__ == "__main__":
    main()
