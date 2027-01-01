"""Data contracts of the Kafka topics: one JSON Schema per topic in `schemas/`.

Three uses of the same files:
  * the producer checks every record before it is sent; one that breaks its contract goes to the
    `dlq.raw` topic with the reason instead of into the immutable raw log;
  * the schema registry holds their versions and refuses a change that cannot read the history
    (BACKWARD compatibility), plus one rule of our own for the consumers (no type may widen);
  * `validate` reads the topics themselves and reports what does not fit.

The bytes on Kafka stay plain JSON (no registry id in front): the raw topics are kept forever and the
Flink jobs read them as JSON. The registry is the contract catalogue and the gate, not a serializer.

    python -m gip_ingest schemas register      # check everything, then register (all or nothing)
    python -m gip_ingest schemas check         # only check against the latest registered versions
    python -m gip_ingest schemas validate      # read the topics and report violations
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import fastjsonschema
import httpx

log = logging.getLogger("gip")

DLQ_TOPIC = "dlq.raw"
COMPATIBILITY = "BACKWARD"


def schema_dir() -> Path:
    return Path(os.environ.get("GIP_SCHEMAS") or Path(__file__).resolve().parents[2] / "schemas")


def load_schemas(directory: Path | None = None) -> dict[str, dict]:
    directory = directory or schema_dir()
    found = {p.stem: json.loads(p.read_text(encoding="utf-8")) for p in sorted(directory.glob("*.json"))}
    if not found:
        raise FileNotFoundError(f"no schemas in {directory}")
    return found


class Contracts:
    def __init__(self, schemas: dict[str, dict] | None = None) -> None:
        self._checks = {topic: fastjsonschema.compile(schema)
                        for topic, schema in (load_schemas() if schemas is None else schemas).items()}

    def violation(self, topic: str, record: dict) -> str | None:
        """Why `record` breaks the contract of `topic`, or None. A topic without a schema has no contract."""
        check = self._checks.get(topic)
        if check is None:
            return None
        try:
            check(record)
        except fastjsonschema.JsonSchemaValueException as exc:
            return exc.message
        return None


def _types(prop: dict) -> set[str]:
    declared = prop.get("type", [])
    return {declared} if isinstance(declared, str) else set(declared)


def widened_types(old: dict, new: dict) -> list[str]:
    """Fields whose new version allows a type the old one did not. BACKWARD compatibility accepts that
    (new readers can still read old data), but the jobs reading the topic today would meet values they
    were not written for."""
    problems = []
    for name, prop in new.get("properties", {}).items():
        before = old.get("properties", {}).get(name)
        if before is None:
            continue
        added = _types(prop) - _types(before)
        if "integer" in added and "number" in _types(before):
            added.discard("integer")
        if added:
            problems.append(f"field '{name}' may now also be {', '.join(sorted(added))}")
    return problems


class Registry:
    """The few calls of the Confluent Schema Registry REST API that are needed."""

    def __init__(self, url: str | None = None, client: httpx.Client | None = None) -> None:
        url = url or os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8086")
        self._c = client or httpx.Client(base_url=url, timeout=30.0)

    @staticmethod
    def subject(topic: str) -> str:
        return f"{topic}-value"

    def latest(self, topic: str) -> dict | None:
        response = self._c.get(f"/subjects/{self.subject(topic)}/versions/latest")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return json.loads(response.json()["schema"])

    def problems(self, topic: str, schema: dict) -> list[str]:
        """Why `schema` may not follow the latest registered version of the topic's contract."""
        current = self.latest(topic)
        if current is None:
            return []
        response = self._c.post(f"/compatibility/subjects/{self.subject(topic)}/versions/latest",
                                params={"verbose": "true"}, json=_payload(schema))
        response.raise_for_status()
        verdict = response.json()
        found = widened_types(current, schema)
        if not verdict["is_compatible"]:
            found += [str(m) for m in verdict.get("messages", [])] or [f"not {COMPATIBILITY} compatible"]
        return found

    def register(self, topic: str, schema: dict) -> int:
        self._c.put(f"/config/{self.subject(topic)}", json={"compatibility": COMPATIBILITY}).raise_for_status()
        response = self._c.post(f"/subjects/{self.subject(topic)}/versions", json=_payload(schema))
        response.raise_for_status()
        return response.json()["id"]


def _payload(schema: dict) -> dict:
    return {"schemaType": "JSON", "schema": json.dumps(schema)}


def check_all(registry: Registry, schemas: dict[str, dict]) -> dict[str, list[str]]:
    return {topic: found for topic, schema in schemas.items() if (found := registry.problems(topic, schema))}


def run(action: str, directory: str | None, url: str | None, topics: list[str], limit: int) -> int:
    schemas = load_schemas(Path(directory) if directory else None)
    if topics:
        schemas = {t: schemas[t] for t in topics}
    if action == "validate":
        return validate(schemas, limit)
    registry = Registry(url)
    broken = check_all(registry, schemas)
    for topic, found in broken.items():
        for problem in found:
            log.error("%s: %s", topic, problem)
    if broken:
        log.error("%d contract(s) would break; nothing registered", len(broken))
        return 1
    if action == "register":
        for topic, schema in schemas.items():
            log.info("%-20s registered (id %d)", topic, registry.register(topic, schema))
    else:
        log.info("%d contracts are compatible with the registry", len(schemas))
    return 0


def validate(schemas: dict[str, dict], limit: int = 0) -> int:
    """Check the messages already on the topics (from the start, or the last `limit` per partition)."""
    from confluent_kafka import Consumer, TopicPartition

    contracts = Contracts(schemas)
    consumer = Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"),
                         "group.id": "gip-contracts-validate", "enable.auto.commit": False})
    total_bad = 0
    try:
        for topic in schemas:
            meta = consumer.list_topics(topic, timeout=30).topics[topic]
            wanted, ends = [], {}
            for partition in meta.partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
                start = max(low, high - limit) if limit else low
                if start < high:
                    wanted.append(TopicPartition(topic, partition, start))
                    ends[partition] = high
            consumer.assign(wanted)
            seen = bad = 0
            while ends:
                messages = consumer.consume(10_000, timeout=10)
                if not messages:
                    break
                for message in messages:
                    if message.error() or message.partition() not in ends:
                        continue
                    end = ends[message.partition()]
                    if message.offset() < end:
                        seen += 1
                        try:
                            problem = contracts.violation(topic, json.loads(message.value()))
                        except ValueError:
                            problem = "not JSON"
                        if problem:
                            bad += 1
                            if bad <= 3:
                                log.warning("%s p%d@%d: %s", topic, message.partition(), message.offset(), problem)
                    if message.offset() >= end - 1:
                        del ends[message.partition()]
            log.info("%-20s checked %9d  violations %d%s", topic, seen, bad,
                     "  (INCOMPLETE: timed out)" if ends else "")
            total_bad += bad + len(ends)
    finally:
        consumer.close()
    return 1 if total_bad else 0
