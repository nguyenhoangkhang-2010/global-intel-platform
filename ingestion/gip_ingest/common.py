"""Shared plumbing: config, HTTP with backoff, Kafka producer."""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Iterable, Iterator

import httpx
import yaml
from confluent_kafka import Producer

from .contracts import DLQ_TOPIC, Contracts

log = logging.getLogger("gip")

TOPICS = {
    "weather": "raw.weather",
    "air": "raw.air_quality",
    "flood": "raw.flood",
    "quake": "raw.quake",
    "traffic": "raw.traffic",
    "river_level": "raw.river_level",
    "flood_warning": "raw.flood_warning",
    "usgs_water": "raw.usgs_water",
    "tide_level": "raw.tide_level",
    "gdacs": "raw.gdacs",
    "eonet": "raw.eonet",
}


@dataclass(frozen=True)
class City:
    id: str
    name: str
    country: str
    lat: float
    lon: float


def load_cities(path: str | None = None, limit: int | None = None) -> list[City]:
    path = path or os.environ.get("GIP_CITIES", "config/cities.yaml")
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)["cities"]
    cities = [City(**c) for c in raw]
    return cities[:limit] if limit else cities


def chunks(items: list, size: int) -> Iterator[list]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def as_list(payload: Any) -> list:
    """Open-Meteo returns an object for one location and an array for several."""
    return payload if isinstance(payload, list) else [payload]


class Http:
    """httpx client with retry, exponential backoff and Open-Meteo rate-limit awareness."""

    def __init__(self) -> None:
        self._c = httpx.Client(
            timeout=60.0,
            headers={"User-Agent": "gip-ingest/0.1 (open-source data engineering project)"},
        )

    def get_json(self, url: str, params: dict | None = None, retries: int = 6,
                 timeout: float | None = None) -> Any:
        return self._get(url, params, retries, timeout, lambda r: r.json())

    def get_text(self, url: str, params: dict | None = None, retries: int = 6,
                 timeout: float | None = None) -> str:
        return self._get(url, params, retries, timeout, lambda r: r.text)

    def _get(self, url: str, params: dict | None, retries: int, timeout: float | None,
             parse) -> Any:  # noqa: ANN001
        """`retries` and `timeout` can be tightened per call for slow, unreliable sources so that
        a failing request gives up in seconds, not minutes."""
        delay = 2.0
        extra = {} if timeout is None else {"timeout": timeout}
        for attempt in range(1, retries + 1):
            try:
                resp = self._c.get(url, params=params, **extra)
                if resp.status_code == 429:
                    # Free tiers throttle per minute / hour / day; wait out the minute window first.
                    wait = min(65.0 * attempt, 900.0)
                    log.warning("429 from %s - sleeping %.0fs (attempt %d)", url, wait, attempt)
                    time.sleep(wait)
                    continue
                resp.raise_for_status()
                if resp.status_code == 204:  # "no content": GDACS answers this when nothing matches
                    return None
                return parse(resp)
            except (httpx.HTTPError, ValueError) as exc:
                if attempt == retries:
                    raise
                log.warning("GET %s failed (%s) - retry in %.0fs", url, exc, delay)
                time.sleep(delay)
                delay = min(delay * 2, 60.0)
        raise RuntimeError("unreachable")


class KafkaOut:
    """Idempotent, batching, compressed producer. `ts_ms` sets the record timestamp so that
    replayed history keeps its event-time in Kafka metadata."""

    def __init__(self, bootstrap: str | None = None, **extra: Any) -> None:
        conf = {
            "bootstrap.servers": bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
            "client.id": "gip-ingest",
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 50,
            "batch.size": 262144,
            "queue.buffering.max.messages": 1_000_000,
        }
        conf.update(extra)
        self._p = Producer(conf)
        self._contracts = Contracts()
        self.sent = 0
        self.failed = 0
        self.rejected = 0

    def _on_delivery(self, err, msg) -> None:  # noqa: ANN001
        if err is not None:
            self.failed += 1
            log.error("delivery failed for %s: %s", msg.topic(), err)

    def send(self, topic: str, key: str, value: dict, ts_ms: int | None = None) -> None:
        """A record that breaks the topic's contract goes to the dead-letter topic with the reason."""
        problem = self._contracts.violation(topic, value)
        if problem:
            self.rejected += 1
            if self.rejected <= 10 or self.rejected % 1000 == 0:
                log.error("contract broken on %s (%s); sent to %s (%d so far)", topic, problem, DLQ_TOPIC,
                          self.rejected)
            value = {"topic": topic, "error": problem, "record": value}
            topic, ts_ms = DLQ_TOPIC, None
        payload = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
        while True:
            try:
                self._p.produce(
                    topic,
                    key=key.encode(),
                    value=payload,
                    timestamp=ts_ms or 0,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._p.poll(0.5)
        self.sent += 1
        self._p.poll(0)

    def send_many(self, topic: str, records: Iterable[tuple[str, dict, int | None]]) -> int:
        n = 0
        for key, value, ts in records:
            self.send(topic, key, value, ts)
            n += 1
        return n

    def flush(self, timeout: float = 60.0) -> None:
        remaining = self._p.flush(timeout)
        if remaining:
            log.error("%d messages still undelivered after flush", remaining)


def now_ms() -> int:
    return int(time.time() * 1000)
