"""The monitored cities: config/cities.yaml plus the operators' changes, followed live.

With GIP_CITY_CHANGES set to the topic where Debezium publishes the table `monitored_cities`
(docker-compose.cdc.yml), the topic is read from the start, which rebuilds the table's present state,
and then followed: a city added with an INSERT is polled within seconds. No consumer group is used; the
topic is small and its history is the state.
"""
from __future__ import annotations

import json
import logging
import os
import threading
from typing import Any

from .common import City, load_cities
from .contracts import Contracts

log = logging.getLogger("gip")


class CityList:
    """The configuration with the table's rows laid over it. Pure: fed with Debezium change events."""

    def __init__(self, configured: list[City]) -> None:
        self._configured = list(configured)
        self._rows: dict[str, dict] = {}
        self._snapshot: Any = None

    def apply(self, change: dict) -> None:
        """Applying an event twice, as Debezium may deliver it after a crash, changes nothing."""
        op = change["op"]
        if op == "r":
            # A snapshot states the whole table. A second one (the connector lost its place) therefore
            # replaces the rows: a delete that happened in between left no event of its own.
            position = (change.get("source") or {}).get("lsn")
            if position != self._snapshot:
                self._rows.clear()
                self._snapshot = position
        if op in ("c", "u", "r"):
            self._rows[change["after"]["id"]] = change["after"]
        elif op == "d":
            self._rows.pop(change["before"]["id"], None)
        elif op == "t":
            self._rows.clear()

    def current(self) -> list[City]:
        """Configured cities in their order, then the added ones by id."""
        rows = dict(self._rows)
        out = []
        for city in self._configured:
            row = rows.pop(city.id, None)
            if row is None:
                out.append(city)
            elif row["active"]:
                out.append(_city(row))
        return out + [_city(rows[i]) for i in sorted(rows) if rows[i]["active"]]


def _city(row: dict) -> City:
    return City(row["id"], row["name"], row["country"], row["lat"], row["lon"])


def describe(before: list[City], after: list[City]) -> str:
    old, new = {c.id: c for c in before}, {c.id: c for c in after}
    parts = [("added", new.keys() - old.keys()), ("removed", old.keys() - new.keys()),
             ("changed", {i for i in old.keys() & new.keys() if old[i] != new[i]})]
    return "; ".join(f"{what} {', '.join(sorted(ids))}" for what, ids in parts if ids)


class CityFeed:
    """Keeps `current()` up to date from the change topic. `changed` is set when the list differs."""

    def __init__(self, topic: str, configured: list[City], consumer: Any = None) -> None:
        if consumer is None:
            from confluent_kafka import Consumer

            consumer = Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
                                 "group.id": "gip-ingest-cities", "enable.auto.commit": False,
                                 "auto.offset.reset": "earliest"})
        self._topic, self._consumer = topic, consumer
        self._list = CityList(configured)
        self._contracts = Contracts()
        self._cities = self._list.current()
        self.changed = threading.Event()

    def current(self) -> list[City]:
        return self._cities

    def _take(self, message: Any) -> None:
        if message.error():
            log.warning("cities: %s", message.error())
            return
        if message.value() is None:
            return
        try:
            change = json.loads(message.value())
            problem = self._contracts.violation(self._topic, change)
            if not problem:
                self._list.apply(change)
        except (ValueError, KeyError, TypeError) as exc:
            problem = repr(exc)
        if problem:                       # one unusable event must not stop the ingestion
            log.error("cities: change at offset %s ignored: %s", message.offset(), problem)

    def load(self, timeout_s: float = 30.0) -> list[City]:
        """Read what is on the topic now. The caller gets the configuration if Kafka does not answer."""
        from confluent_kafka import KafkaException, TopicPartition

        part = TopicPartition(self._topic, 0, 0)
        try:
            low, high = self._consumer.get_watermark_offsets(part, timeout=timeout_s)
        except KafkaException as exc:
            log.error("cities: cannot read %s (%s); starting with the configured cities", self._topic, exc)
            low = high = 0
        part.offset = low
        self._consumer.assign([part])
        offset = low - 1
        while offset < high - 1:
            message = self._consumer.poll(timeout_s)
            if message is None:
                log.error("cities: %s stopped at offset %d of %d", self._topic, offset, high)
                break
            self._take(message)
            if not message.error():
                offset = message.offset()
        self._cities = self._list.current()
        return self._cities

    def follow(self) -> None:
        """Run `step` forever, in a daemon thread."""
        def loop() -> None:
            while True:
                self.step(1.0)

        threading.Thread(target=loop, name="cities", daemon=True).start()

    def step(self, timeout_s: float) -> None:
        message = self._consumer.poll(timeout_s)
        if message is None:
            return
        self._take(message)
        after = self._list.current()
        if after != self._cities:
            log.info("cities: %s (%d monitored)", describe(self._cities, after), len(after))
            self._cities = after
            self.changed.set()


def open_feed() -> CityFeed | None:
    topic = os.environ.get("GIP_CITY_CHANGES")
    if not topic:
        return None
    feed = CityFeed(topic, load_cities())
    feed.load()
    return feed


def select(cities: list[City], ids: list[str] | None, limit: int | None) -> list[City]:
    """The cities of a backfill: those named, or the first `limit`."""
    if not ids:
        return cities[:limit] if limit else cities
    known = {c.id: c for c in cities}
    missing = [i for i in ids if i not in known]
    if missing:
        raise SystemExit(f"unknown city: {', '.join(missing)}")
    return [known[i] for i in ids]
