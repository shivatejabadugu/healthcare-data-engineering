"""Incremental CDC-style loads with merge keys.

The daily batch rebuilds silver/gold idempotently by logical date,
which is correct but wasteful once a feed only changes a few rows a
day. This module is the incremental alternative: change events
(insert / update / delete) carrying a source sequence number are
applied to a keyed target state, the same shape a Delta ``MERGE``
applies to a Delta table. ``merge_sql`` renders that MERGE so the
local semantics and the Databricks statement cannot drift apart.

Four decisions worth stating:

1. **Merge keys are declared once, per entity.** ``MERGE_KEYS`` names
   the natural key of every silver entity (the same grain each
   conformance module collapses to). An event whose row is missing a
   key field quarantines with a reason instead of merging on a
   partial key and corrupting a neighbour row.
2. **Sequence decides, arrival order does not.** Events apply in
   source-sequence order; an event at or behind the sequence already
   stored for its key is stale and skipped, so a late-arriving older
   update can never overwrite a newer one. Deletes leave a tombstone
   carrying their sequence, so a stale insert cannot resurrect a
   deleted row -- only a genuinely newer insert can.
3. **Replay is a no-op.** Applied ``event_id``\\ s are remembered in
   the state (and its checkpoint), so re-applying a whole batch --
   the retry-after-crash case -- counts duplicates and changes
   nothing. An update whose payload hash matches the stored row is
   also a no-op, but still advances the stored sequence.
4. **The checkpoint only advances past applied work.** Per entity,
   the checkpoint is the highest sequence applied (insert, update,
   delete, or no-op). Quarantined and stale events never advance it,
   so a fixed-and-replayed event is never silently skipped over.

``diff_snapshots`` is the capture side for sources that can only
export full snapshots: it diffs two row sets on the merge key and
emits the insert/update/delete events that turn one into the other,
with deterministic event ids so re-diffing the same pair replays as
duplicates. Synthetic data only; rows here are conformed silver
rows, never raw source payloads.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field

# Natural (merge) key per silver entity: the grain each conformance
# module collapses to. Composite keys are the entities whose silver
# row is one-per-(patient, code), not one-per-resource-id.
MERGE_KEYS: dict[str, tuple[str, ...]] = {
    "patient": ("patient_id",),
    "encounter": ("encounter_id",),
    "claim": ("claim_id",),
    "condition": ("patient_id", "icd10_code"),
    "observation": ("observation_id",),
    "medication_request": ("patient_id", "rxnorm_code"),
    "procedure": ("procedure_id",),
    "diagnostic_report": ("report_id",),
    "coverage": ("coverage_id",),
    "practitioner": ("practitioner_id",),
}

VALID_OPS = {"insert", "update", "delete"}

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$")
_COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def row_hash(row: dict) -> str:
    """Stable hash of a row, independent of dict key order."""
    canonical = json.dumps(row, sort_keys=True, separators=(",", ":"),
                           default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def merge_key(entity: str, row: dict) -> tuple | None:
    """The merge-key tuple for a row, or None if a key field is absent."""
    fields = MERGE_KEYS.get(entity)
    if fields is None or not isinstance(row, dict):
        return None
    values = tuple(row.get(name) for name in fields)
    if any(value is None or value == "" for value in values):
        return None
    return values


@dataclass(frozen=True)
class ChangeEvent:
    """One CDC change: an op on one keyed row at a source sequence."""

    event_id: str
    entity: str
    op: str  # insert | update | delete
    sequence: int  # source LSN / commit order; higher is newer
    row: dict  # full row for insert/update; key fields only for delete
    changed_at: str = ""  # ISO-8601 source commit time, informational
    source_system: str = ""


@dataclass
class CdcState:
    """Keyed target state: live rows, tombstones, replay memory.

    ``rows`` maps (entity, key tuple) -> (row, sequence); a row of
    None is a tombstone left by a delete. ``checkpoints`` is the
    per-entity high-water sequence actually applied.
    """

    rows: dict[tuple, tuple[dict | None, int]] = field(default_factory=dict)
    seen_event_ids: set[str] = field(default_factory=set)
    checkpoints: dict[str, int] = field(default_factory=dict)

    def live_rows(self, entity: str) -> list[dict]:
        """Current (non-deleted) rows for one entity, key order."""
        return [row for (ent, _), (row, _) in sorted(self.rows.items())
                if ent == entity and row is not None]

    def checkpoint(self) -> dict:
        """JSON-safe snapshot; restoring and replaying is a no-op."""
        return {
            "rows": [
                {"entity": entity, "key": list(key), "row": row,
                 "sequence": sequence}
                for (entity, key), (row, sequence)
                in sorted(self.rows.items())
            ],
            "seen_event_ids": sorted(self.seen_event_ids),
            "checkpoints": dict(sorted(self.checkpoints.items())),
        }

    @classmethod
    def restore(cls, checkpoint: dict) -> "CdcState":
        state = cls()
        for entry in checkpoint["rows"]:
            state.rows[(entry["entity"], tuple(entry["key"]))] = (
                entry["row"], entry["sequence"])
        state.seen_event_ids = set(checkpoint["seen_event_ids"])
        state.checkpoints = dict(checkpoint["checkpoints"])
        return state


@dataclass
class CdcResult:
    state: CdcState
    quarantine: list[dict] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def reconciles(self) -> bool:
        """Every received event is accounted for exactly once."""
        s = self.stats
        return s["received"] == (
            s["inserted"] + s["updated"] + s["deleted"] + s["no_op"]
            + s["stale_skipped"] + s["duplicates_skipped"]
            + s["quarantined"])


def _validate(event: ChangeEvent) -> str | None:
    """Quarantine reason for a malformed event, else None."""
    if event.entity not in MERGE_KEYS:
        return f"unknown_entity:{event.entity}"
    if event.op not in VALID_OPS:
        return f"invalid_op:{event.op}"
    if not isinstance(event.sequence, int) or isinstance(event.sequence, bool) \
            or event.sequence < 0:
        return "invalid_sequence"
    if not event.event_id:
        return "missing_event_id"
    if merge_key(event.entity, event.row) is None:
        missing = [name for name in MERGE_KEYS[event.entity]
                   if not isinstance(event.row, dict)
                   or event.row.get(name) in (None, "")]
        return "missing_merge_key:" + ",".join(missing)
    return None


def apply_cdc_batch(state: CdcState,
                    events: list[ChangeEvent]) -> CdcResult:
    """Apply one CDC batch to the target state, in sequence order.

    Insert and update are both upserts at apply time (the op records
    source intent; the merge decides insert-vs-update by whether a
    live row exists), which is what makes a replayed or reordered
    batch converge instead of erroring. The input state is mutated
    and returned inside the result.
    """
    stats = {"received": len(events), "inserted": 0, "updated": 0,
             "deleted": 0, "no_op": 0, "stale_skipped": 0,
             "duplicates_skipped": 0, "quarantined": 0}
    quarantine: list[dict] = []

    valid: list[ChangeEvent] = []
    for event in events:
        reason = _validate(event)
        if reason is not None:
            stats["quarantined"] += 1
            quarantine.append({"event_id": event.event_id,
                               "entity": event.entity, "op": event.op,
                               "sequence": event.sequence,
                               "reason": reason})
        else:
            valid.append(event)

    for event in sorted(valid, key=lambda e: (e.sequence, e.event_id)):
        if event.event_id in state.seen_event_ids:
            stats["duplicates_skipped"] += 1
            continue
        state.seen_event_ids.add(event.event_id)
        key = (event.entity, merge_key(event.entity, event.row))
        stored_row, stored_sequence = state.rows.get(key, (None, -1))
        if event.sequence <= stored_sequence:
            stats["stale_skipped"] += 1
            continue
        if event.op == "delete":
            # Tombstone even when no live row exists: it is the only
            # thing stopping a stale insert from resurrecting the key.
            state.rows[key] = (None, event.sequence)
            stats["deleted"] += 1
        elif stored_row is not None and row_hash(stored_row) == row_hash(event.row):
            state.rows[key] = (stored_row, event.sequence)
            stats["no_op"] += 1
        elif stored_row is None:
            state.rows[key] = (dict(event.row), event.sequence)
            stats["inserted"] += 1
        else:
            state.rows[key] = (dict(event.row), event.sequence)
            stats["updated"] += 1
        if event.sequence > state.checkpoints.get(event.entity, -1):
            state.checkpoints[event.entity] = event.sequence

    return CdcResult(state=state, quarantine=quarantine, stats=stats)


def diff_snapshots(entity: str, before: list[dict], after: list[dict],
                   *, sequence_start: int = 1,
                   source_system: str = "snapshot-diff") -> list[ChangeEvent]:
    """CDC events turning one full snapshot into the next.

    Rows are matched on the entity's merge key; a key only in
    ``after`` inserts, only in ``before`` deletes (key fields only),
    in both with a different payload hash updates. Unchanged rows
    emit nothing. Event ids hash entity + key + op + payload, so
    re-diffing the same pair produces the same ids and replays as
    duplicates. Sequences are assigned in key order from
    ``sequence_start``. Raises ValueError on an unknown entity, a
    row missing its merge key, or a duplicated key inside one
    snapshot -- diffing either would silently lose a row.
    """
    if entity not in MERGE_KEYS:
        raise ValueError(f"unknown entity: {entity}")

    def index(rows: list[dict], label: str) -> dict[tuple, dict]:
        indexed: dict[tuple, dict] = {}
        for row in rows:
            key = merge_key(entity, row)
            if key is None:
                raise ValueError(f"{label} row missing merge key: {row!r}")
            if key in indexed:
                raise ValueError(f"{label} snapshot duplicates key {key}")
            indexed[key] = row
        return indexed

    old, new = index(before, "before"), index(after, "after")
    events: list[ChangeEvent] = []
    sequence = sequence_start
    for key in sorted(set(old) | set(new)):
        if key not in old:
            op, row = "insert", new[key]
        elif key not in new:
            op = "delete"
            row = {name: old[key][name] for name in MERGE_KEYS[entity]}
        elif row_hash(old[key]) != row_hash(new[key]):
            op, row = "update", new[key]
        else:
            continue
        digest = hashlib.sha256(
            f"{entity}|{key}|{op}|{row_hash(row)}".encode()).hexdigest()
        events.append(ChangeEvent(
            event_id=f"cdc-{digest[:16]}", entity=entity, op=op,
            sequence=sequence, row=dict(row), source_system=source_system))
        sequence += 1
    return events


def merge_sql(entity: str, *, target_table: str, staging_table: str,
              columns: list[str]) -> str:
    """Delta MERGE applying a staged CDC batch to a silver table.

    The staging table carries the row columns plus ``_cdc_op`` and
    ``_cdc_sequence``; the target carries ``_cdc_sequence`` (last
    applied change per key) and ``_cdc_deleted``. Deletes update the
    row into a tombstone instead of physically deleting it -- the
    SQL twin of the tombstones above -- so the sequence guard can
    still reject a stale insert for a deleted key; readers filter
    ``_cdc_deleted = false``. A delete for a key the target has
    never seen inserts a tombstone (key columns + sequence, payload
    columns null in staging). Identifiers are validated, never
    interpolated raw.
    """
    if entity not in MERGE_KEYS:
        raise ValueError(f"unknown entity: {entity}")
    for table in (target_table, staging_table):
        if not _IDENTIFIER.match(table):
            raise ValueError(f"invalid table identifier: {table!r}")
    if not columns or any(not _COLUMN.match(c) for c in columns):
        raise ValueError(f"invalid column list: {columns!r}")
    missing = [c for c in MERGE_KEYS[entity] if c not in columns]
    if missing:
        raise ValueError(f"columns missing merge key fields: {missing}")

    keys = MERGE_KEYS[entity]
    on_clause = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    update_set = ",\n        ".join(
        [f"t.{c} = s.{c}" for c in columns if c not in keys]
        + ["t._cdc_sequence = s._cdc_sequence",
           "t._cdc_deleted = false"])
    insert_columns = ", ".join(columns + ["_cdc_sequence", "_cdc_deleted"])
    insert_values = ", ".join([f"s.{c}" for c in columns]
                              + ["s._cdc_sequence", "false"])
    tombstone_values = ", ".join([f"s.{c}" for c in columns]
                                 + ["s._cdc_sequence", "true"])
    return f"""-- Incremental CDC merge for {entity} on ({", ".join(keys)}).
-- Tombstones (_cdc_deleted) are retained so the sequence guard can
-- reject stale inserts for deleted keys; readers filter them out.
MERGE INTO {target_table} AS t
USING {staging_table} AS s
ON {on_clause}
WHEN MATCHED AND s._cdc_sequence > t._cdc_sequence
     AND s._cdc_op = 'delete' THEN UPDATE SET
        t._cdc_sequence = s._cdc_sequence,
        t._cdc_deleted = true
WHEN MATCHED AND s._cdc_sequence > t._cdc_sequence THEN UPDATE SET
        {update_set}
WHEN NOT MATCHED AND s._cdc_op = 'delete' THEN
    INSERT ({insert_columns})
    VALUES ({tombstone_values})
WHEN NOT MATCHED THEN
    INSERT ({insert_columns})
    VALUES ({insert_values});"""
