"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = seed_path or RAW_DATA_DIR / "logix_shipments_seed.json"
    seed_shipments = json.loads(path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    # Slot must exist BEFORE the first write, otherwise the inserts are not retained for CDC.
    db.create_replication_slot("logix_m1_slot", start_lsn=0)
    for shipment in seed_shipments:
        db.insert_shipment(shipment)

    # Intermediate hop: DELIVERY_FAILED only lives between two updates.
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    # Read path 1: nightly batch = snapshot of the CURRENT table state.
    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [row["shipment_id"] for row in batch_rows]

    # Read path 2: log-based CDC = every committed change in WAL order.
    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)
    cdc_delete_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id and isinstance(e["value"], dict) and e["value"]["op"] == "d"
    ]
    # Tombstone has value=None, so it must be filtered BEFORE touching e["value"][...].
    tombstone_events = [e for e in cdc_events if e["key"] == delete_shipment_id and e["value"] is None]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if e["key"] == hop_shipment_id and isinstance(e["value"], dict) and e["value"]["after"] is not None
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        # A hard-deleted row leaves no trace in a snapshot, so batch cannot report the delete.
        "batch_saw_delete": delete_shipment_id in batch_shipment_ids,
        "batch_saw_intermediate_failed": any(row["status"] == "DELIVERY_FAILED" for row in batch_rows),
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    outbox_event: Dict[str, Any] = {
        "id": event_id,
        "aggregatetype": "Shipment",
        "aggregateid": order["shipment_id"],
        "type": event_type,
        "payload": order,
    }
    if "updated_at_ms" in order:
        outbox_event["created_at_ms"] = order["updated_at_ms"]

    # Both inserts join the SAME transaction (engine reuses an open tx), so they
    # commit together or roll back together -> no dual-write gap.
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated mid-tx failure between order write and outbox write")
        db.insert_outbox_event(outbox_event)
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    payload = outbox_record["payload"]
    value = json.loads(payload) if isinstance(payload, str) else payload
    # Key = aggregateid -> same shipment always hashes to the same partition (per-key FIFO).
    return broker.produce(
        topic,
        key=str(outbox_record["aggregateid"]),
        value=value,
        headers={"event_id": str(outbox_record["id"]), "event_type": str(outbox_record["type"])},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    max_offset_by_partition: Dict[int, int] = {}
    processed = 0

    for msg in messages:
        max_offset_by_partition[msg.partition] = max(
            max_offset_by_partition.get(msg.partition, -1), msg.offset
        )
        if msg.value is not None:  # tombstone: nothing to apply, but it still counts as consumed
            _apply_cdc_event_to_sink(sink, msg)
        processed += 1

        if crash_after_n is not None and processed == crash_after_n:
            # Sink already written, offsets NOT committed -> these messages will be redelivered.
            raise SimulatedCrashError(
                f"Simulated consumer crash after {processed} messages (before offset commit)"
            )

    # At-least-once: commit only after every message of the batch reached the sink.
    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)
    return processed


def _apply_cdc_event_to_sink(sink: CodSinkTable, msg: KafkaMessage) -> None:
    """Apply one Debezium envelope to the sink according to the sink mode."""
    value = msg.value or {}
    op = value["op"]
    lsn = int(value["lsn"])

    if op in ("c", "u", "r"):
        after = value["after"]
        row = (after["shipment_id"], after["depot_id"], int(after["cod_amount_vnd"]), after["status"], lsn)
        if sink.mode == "merge":
            sink.upsert_shipment(*row)
        else:
            sink.append_shipment(*row)
    elif op == "d":
        if sink.mode == "merge":
            shipment_id = (value.get("before") or {}).get("shipment_id", msg.key)
            sink.delete_shipment(shipment_id, lsn)
        # append sink: blind INSERT-only, it cannot remove earlier rows -> ignore delete
    else:
        raise ValueError(f"Unsupported CDC op {op!r} for key {msg.key}")


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = events_path or RAW_DATA_DIR / "logix_cod_events.jsonl"
    events = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    golden = _run_sink_scenario(events, mode="merge", crash_after_n=None)
    merge = _run_sink_scenario(events, mode="merge", crash_after_n=crash_after_n)
    append_baseline = _run_sink_scenario(events, mode="append", crash_after_n=None)
    append = _run_sink_scenario(events, mode="append", crash_after_n=crash_after_n)

    golden_sha = golden.sha256_checksum()
    merge_sha = merge.sha256_checksum()
    append_sha = append.sha256_checksum()
    append_baseline_sha = append_baseline.sha256_checksum()

    merge_matches_golden = (
        merge.row_count() == golden.row_count()
        and merge.total_cod_vnd() == golden.total_cod_vnd()
        and merge_sha == golden_sha
    )
    replay_extra_rows = append.row_count() - append_baseline.row_count()

    return {
        "golden_count": golden.row_count(),
        "golden_total_cod_vnd": golden.total_cod_vnd(),
        "golden_sha256": golden_sha,
        "merge_count": merge.row_count(),
        "merge_total_cod_vnd": merge.total_cod_vnd(),
        "merge_sha256": merge_sha,
        "merge_matches_golden": merge_matches_golden,
        "append_count": append.row_count(),
        "append_total_cod_vnd": append.total_cod_vnd(),
        "append_sha256": append_sha,
        # Corruption = what replay changed vs. the same append workload without a crash.
        "append_corrupted": replay_extra_rows > 0 or append_sha != append_baseline_sha,
        "append_baseline_count": append_baseline.row_count(),
        "append_baseline_total_cod_vnd": append_baseline.total_cod_vnd(),
        "append_baseline_sha256": append_baseline_sha,
        "replay_extra_rows": replay_extra_rows,
    }


CDC_TOPIC = "logix.public.cod_shipments"


def _run_sink_scenario(
    events: List[Dict[str, Any]],
    mode: str,
    crash_after_n: Optional[int],
) -> CodSinkTable:
    """One isolated run: fresh broker + fresh sink, optional crash, then replay."""
    broker = LocalKafkaBroker()
    broker.create_topic(CDC_TOPIC, num_partitions=6)
    for event in events:
        broker.produce(CDC_TOPIC, key=event["key"], value=event["value"])

    sink = CodSinkTable(mode=mode)
    group_id = f"cod-settlement-{mode}"
    try:
        consume_batch_with_sink(broker, CDC_TOPIC, group_id, sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        # Offsets were never committed -> replay redelivers the batch from the old offsets.
        consume_batch_with_sink(broker, CDC_TOPIC, group_id, sink, crash_after_n=None)
    return sink


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    slot = "logix_cod_slot"
    db = SourceDatabase()
    db.create_replication_slot(slot, start_lsn=0)

    # Connector stops but the slot stays -> WAL from non-CDC tables keeps piling up.
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)
    lag_while_paused = db.get_slot_lag_bytes(slot)
    alert_triggered = lag_while_paused > wal_alert_threshold_bytes

    # Recovery A: connector back + heartbeat write into a published table advances confirmed_flush_lsn.
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_heartbeat = db.get_slot_lag_bytes(slot)

    # Recovery B: long-term stop -> drop slot so nothing pins WAL, then reclaim.
    db.drop_replication_slot(slot)
    db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": retained_after_drop,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        version = registry.register_raw(subject, candidate_schema)
        return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        prev = prev_fields.get(name)
        if prev is None:
            # New reader meets old records that lack this field -> needs a default to fill it.
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(f"new required field '{name}' has no default; old records cannot be read")
        elif field.get("type") != prev.get("type"):
            breaking_fields.append(name)
            reasons.append(
                f"field '{name}' changed type {prev.get('type')} -> {field.get('type')}; old values no longer match"
            )

    if breaking_fields:
        return {"compatible": False, "registered_version": None, "breaking_fields": breaking_fields, "reasons": reasons}

    version = registry.register_raw(subject, candidate_schema)
    return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )
    for label, prefix in (
        ("merge  no crash (golden)", "golden"),
        ("merge  crash + replay   ", "merge"),
        ("append no crash         ", "append_baseline"),
        ("append crash + replay   ", "append"),
    ):
        print(
            f"    {label}: rows={m3[prefix + '_count']:>2} "
            f"| total_cod_vnd={m3[prefix + '_total_cod_vnd']:>10,} "
            f"| sha256={m3[prefix + '_sha256'][:16]}..."
        )
    print(f"    replay_extra_rows={m3['replay_extra_rows']}")

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
        for key in ("v2_additive_with_default", "v3_breaking_required_no_default", "v4_breaking_type_change"):
            r = check_schema_evolution_backward(reg, schemas["subject"], schemas[key])
            print(
                f"    {key}: compatible={r['compatible']} | version={r['registered_version']} "
                f"| breaking={r['breaking_fields']} | reasons={r['reasons']}"
            )
    print("Smoke run finished without crashing.")


if __name__ == "__main__":
    main()
