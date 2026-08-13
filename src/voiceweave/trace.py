from __future__ import annotations

import hmac
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .models import DomainEvent, SessionState, canonical_json, redact, sha256
from .reducer import assert_invariants, reduce_state

ZERO_HASH = "0" * 64
SCHEMA_VERSION = 2


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS sessions (
  session_id TEXT PRIMARY KEY,
  created_at TEXT NOT NULL,
  resume_token_hash TEXT NOT NULL,
  resume_expires_ms INTEGER NOT NULL,
  privacy TEXT NOT NULL,
  state_json TEXT NOT NULL,
  state_digest TEXT NOT NULL,
  closed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS events (
  store_seq INTEGER PRIMARY KEY,
  trace_seq INTEGER NOT NULL,
  session_id TEXT NOT NULL REFERENCES sessions(session_id),
  schema_version INTEGER NOT NULL,
  state_version INTEGER NOT NULL,
  kind TEXT NOT NULL,
  event_id TEXT NOT NULL UNIQUE,
  causation_id TEXT,
  correlation_id TEXT,
  turn_id TEXT,
  connection_id TEXT,
  logical_ms INTEGER NOT NULL,
  mono_ns INTEGER NOT NULL,
  recorded_at_utc TEXT NOT NULL,
  state_changing INTEGER NOT NULL,
  payload_json TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL,
  prev_event_hash TEXT NOT NULL,
  event_hash TEXT NOT NULL,
  state_digest TEXT NOT NULL,
  redaction_json TEXT NOT NULL,
  UNIQUE(session_id, trace_seq)
);
CREATE TABLE IF NOT EXISTS event_ids (
  event_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL,
  store_seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tool_idempotency (
  tool_name TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  call_id TEXT NOT NULL,
  argument_digest TEXT NOT NULL,
  status TEXT NOT NULL,
  outcome_certainty TEXT NOT NULL,
  result_json TEXT,
  provider_operation_id TEXT,
  created_trace_seq INTEGER NOT NULL,
  updated_trace_seq INTEGER NOT NULL,
  PRIMARY KEY(tool_name, idempotency_key)
);
CREATE TABLE IF NOT EXISTS deliveries (
  order_id TEXT PRIMARY KEY,
  delivery_date TEXT NOT NULL,
  mutation_count INTEGER NOT NULL DEFAULT 0,
  last_idempotency_key TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS artifacts (
  artifact_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  path TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  byte_length INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS state_snapshots (
  session_id TEXT NOT NULL,
  state_version INTEGER NOT NULL,
  state_json TEXT NOT NULL,
  state_digest TEXT NOT NULL,
  PRIMARY KEY(session_id, state_version)
);
"""


class TraceError(RuntimeError):
    pass


class DuplicateEvent(TraceError):
    def __init__(self, event_id: str, conflicting: bool = False):
        super().__init__(event_id)
        self.event_id = event_id
        self.conflicting = conflicting


def _locked(method: Any) -> Any:
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            return method(self, *args, **kwargs)

    return wrapper


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class TraceStore:
    def __init__(self, path: str | Path, *, privacy: str = "redacted") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.privacy = privacy
        self._lock = threading.RLock()
        self.db = sqlite3.connect(self.path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    @_locked
    def create_session(
        self, session_id: str, resume_token_hash: str, expires_ms: int, state: SessionState
    ) -> None:
        state_json = canonical_json(redact(state.to_dict(), privacy=self.privacy))
        self.db.execute(
            "INSERT INTO sessions(session_id,created_at,resume_token_hash,resume_expires_ms,privacy,state_json,state_digest) VALUES(?,?,?,?,?,?,?)",
            (
                session_id,
                utc_now(),
                resume_token_hash,
                expires_ms,
                self.privacy,
                state_json,
                sha256(state_json),
            ),
        )
        self.db.commit()

    @_locked
    def session_row(self, session_id: str) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM sessions WHERE session_id=?", (session_id,)
        ).fetchone()

    @_locked
    def update_session(self, state: SessionState) -> None:
        state_json = canonical_json(redact(state.to_dict(), privacy=self.privacy))
        self.db.execute(
            "UPDATE sessions SET state_json=?, state_digest=?, closed=? WHERE session_id=?",
            (
                state_json,
                sha256(state_json),
                int(state.lifecycle in {"CLOSED", "FAILED"}),
                state.session_id,
            ),
        )
        self.db.commit()

    @_locked
    def validate_resume_token(self, session_id: str, token_hash: str, now_ms: int) -> bool:
        row = self.session_row(session_id)
        return bool(
            row
            and hmac.compare_digest(str(row["resume_token_hash"]), token_hash)
            and int(row["resume_expires_ms"]) >= now_ms
        )

    @_locked
    def set_resume_deadline(self, session_id: str, expires_ms: int) -> None:
        self.db.execute(
            "UPDATE sessions SET resume_expires_ms=? WHERE session_id=?",
            (expires_ms, session_id),
        )
        self.db.commit()

    @_locked
    def append(
        self,
        session_id: str,
        state: SessionState,
        event: DomainEvent,
        *,
        logical_ms: int = 0,
        mono_ns: int = 0,
        reservation: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload = redact(event.payload, privacy=self.privacy)
        payload_json = canonical_json(payload)
        payload_hash = sha256(payload_json)
        event_id = event.event_id or f"evt_{session_id}_{state.state_version + 1}"
        existing = self.db.execute(
            "SELECT * FROM event_ids WHERE event_id=?", (event_id,)
        ).fetchone()
        if existing:
            if existing["payload_sha256"] != payload_hash:
                raise DuplicateEvent(event_id, conflicting=True)
            raise DuplicateEvent(event_id)
        state_json = canonical_json(redact(state.to_dict(), privacy=self.privacy))
        state_digest = sha256(state_json)
        if state_digest != state.digest(self.privacy):
            raise TraceError("state digest construction mismatch")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            max_store = self.db.execute(
                "SELECT COALESCE(MAX(store_seq),0) AS n FROM events"
            ).fetchone()["n"]
            previous = self.db.execute(
                "SELECT trace_seq,event_hash FROM events WHERE session_id=? ORDER BY trace_seq DESC LIMIT 1",
                (session_id,),
            ).fetchone()
            trace_seq = int(previous["trace_seq"] if previous else 0) + 1
            prev_hash = str(previous["event_hash"] if previous else ZERO_HASH)
            store_seq = int(max_store) + 1
            timestamp = utc_now()
            body = {
                "schema_version": SCHEMA_VERSION,
                "store_seq": store_seq,
                "trace_seq": trace_seq,
                "session_id": session_id,
                "state_version": state.state_version,
                "kind": event.kind,
                "event_id": event_id,
                "causation_id": event.causation_id,
                "correlation_id": event.correlation_id,
                "turn_id": event.turn_id,
                "connection_id": event.connection_id,
                "recorded_at_utc": timestamp,
                "mono_ns": mono_ns,
                "logical_ms": logical_ms,
                "state_changing": bool(event.state_changing),
                "payload": payload,
                "payload_sha256": payload_hash,
                "prev_event_hash": prev_hash,
                "state_digest": state_digest,
                "redaction": {"policy": self.privacy, "fields": []},
            }
            event_hash = sha256(canonical_json(body))
            self.db.execute(
                "INSERT INTO events(store_seq,trace_seq,session_id,schema_version,state_version,kind,event_id,causation_id,correlation_id,turn_id,connection_id,logical_ms,mono_ns,recorded_at_utc,state_changing,payload_json,payload_sha256,prev_event_hash,event_hash,state_digest,redaction_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    store_seq,
                    trace_seq,
                    session_id,
                    SCHEMA_VERSION,
                    state.state_version,
                    event.kind,
                    event_id,
                    event.causation_id,
                    event.correlation_id,
                    event.turn_id,
                    event.connection_id,
                    logical_ms,
                    mono_ns,
                    timestamp,
                    int(event.state_changing),
                    payload_json,
                    payload_hash,
                    prev_hash,
                    event_hash,
                    state_digest,
                    canonical_json(body["redaction"]),
                ),
            )
            self.db.execute(
                "INSERT INTO event_ids(event_id,session_id,payload_sha256,store_seq) VALUES(?,?,?,?)",
                (event_id, session_id, payload_hash, store_seq),
            )
            if reservation:
                self.db.execute(
                    "INSERT INTO tool_idempotency(tool_name,idempotency_key,call_id,argument_digest,status,outcome_certainty,created_trace_seq,updated_trace_seq) VALUES(?,?,?,?,?,?,?,?)",
                    (
                        reservation["tool_name"],
                        reservation["idempotency_key"],
                        reservation["call_id"],
                        reservation["argument_digest"],
                        "RESERVED",
                        "unknown",
                        trace_seq,
                        trace_seq,
                    ),
                )
            self.db.execute(
                "UPDATE sessions SET state_json=?,state_digest=? WHERE session_id=?",
                (state_json, state_digest, session_id),
            )
            if state.state_version and state.state_version % 100 == 0:
                self.db.execute(
                    "INSERT OR REPLACE INTO state_snapshots(session_id,state_version,state_json,state_digest) VALUES(?,?,?,?)",
                    (session_id, state.state_version, state_json, state_digest),
                )
            self.db.commit()
            return {**body, "event_hash": event_hash}
        except Exception:
            self.db.rollback()
            raise

    @_locked
    def update_tool(self, tool: dict[str, Any], trace_seq: int) -> None:
        self.db.execute(
            "UPDATE tool_idempotency SET status=?,outcome_certainty=?,result_json=?,provider_operation_id=?,updated_trace_seq=? WHERE tool_name=? AND idempotency_key=?",
            (
                tool["status"],
                tool.get("outcome_certainty", "unknown"),
                tool.get("result"),
                tool.get("provider_operation_id"),
                trace_seq,
                tool["tool"],
                tool["idempotency_key"],
            ),
        )
        self.db.commit()

    @_locked
    def get_idempotency(self, tool_name: str, key: str) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM tool_idempotency WHERE tool_name=? AND idempotency_key=?",
            (tool_name, key),
        ).fetchone()

    @_locked
    def mutate_delivery(
        self, order_id: str, new_date: str, key: str, *, tool_name: str = "reschedule_delivery"
    ) -> dict[str, Any]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            idempotency = self.db.execute(
                "SELECT * FROM tool_idempotency WHERE tool_name=? AND idempotency_key=?",
                (tool_name, key),
            ).fetchone()
            if (
                idempotency
                and idempotency["status"] in {"SUCCEEDED", "RECONCILED_SUCCEEDED"}
                and idempotency["result_json"]
            ):
                result = json.loads(idempotency["result_json"])
                result["duplicate"] = True
                self.db.commit()
                return result
            existing = self.db.execute(
                "SELECT * FROM deliveries WHERE order_id=?", (order_id,)
            ).fetchone()
            if existing and existing["last_idempotency_key"] == key:
                result = {
                    "order_id": order_id,
                    "delivery_date": existing["delivery_date"],
                    "mutation_count": existing["mutation_count"],
                    "duplicate": True,
                }
                self.db.execute(
                    "UPDATE tool_idempotency SET status='SUCCEEDED',outcome_certainty='known',result_json=? WHERE tool_name=? AND idempotency_key=?",
                    (canonical_json(result), tool_name, key),
                )
                self.db.commit()
                return result
            if existing:
                self.db.execute(
                    "UPDATE deliveries SET delivery_date=?,mutation_count=mutation_count+1,last_idempotency_key=? WHERE order_id=?",
                    (new_date, key, order_id),
                )
                count = int(existing["mutation_count"]) + 1
            else:
                self.db.execute(
                    "INSERT INTO deliveries(order_id,delivery_date,mutation_count,last_idempotency_key) VALUES(?,?,?,?)",
                    (order_id, new_date, 1, key),
                )
                count = 1
            result = {
                "order_id": order_id,
                "delivery_date": new_date,
                "mutation_count": count,
                "duplicate": False,
            }
            self.db.execute(
                "UPDATE tool_idempotency SET status='SUCCEEDED',outcome_certainty='known',result_json=? WHERE tool_name=? AND idempotency_key=?",
                (canonical_json(result), tool_name, key),
            )
            self.db.commit()
            return result
        except Exception:
            self.db.rollback()
            raise

    @_locked
    def mutation_count(self, order_id: str = "31415") -> int:
        row = self.db.execute(
            "SELECT mutation_count FROM deliveries WHERE order_id=?", (order_id,)
        ).fetchone()
        return int(row[0]) if row else 0

    @_locked
    def events(self, session_id: str | None = None) -> list[sqlite3.Row]:
        if session_id:
            return list(
                self.db.execute(
                    "SELECT * FROM events WHERE session_id=? ORDER BY store_seq", (session_id,)
                )
            )
        return list(self.db.execute("SELECT * FROM events ORDER BY store_seq"))

    def export_jsonl(self, out: str | Path, session_id: str | None = None) -> int:
        rows = self.events(session_id)
        path = Path(out)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(canonical_json(row_to_record(row)) + "\n")
        return len(rows)

    @_locked
    def sessions(self) -> list[str]:
        return [
            row[0] for row in self.db.execute("SELECT session_id FROM sessions ORDER BY created_at")
        ]

    @_locked
    def trace_cursor(self, session_id: str) -> int:
        row = self.db.execute(
            "SELECT COALESCE(MAX(trace_seq),0) FROM events WHERE session_id=?", (session_id,)
        ).fetchone()
        return int(row[0])


def row_to_record(row: sqlite3.Row) -> dict[str, Any]:
    payload = json.loads(row["payload_json"])
    return {
        "schema_version": row["schema_version"],
        "store_seq": row["store_seq"],
        "trace_seq": row["trace_seq"],
        "session_id": row["session_id"],
        "state_version": row["state_version"],
        "kind": row["kind"],
        "event_id": row["event_id"],
        "causation_id": row["causation_id"],
        "correlation_id": row["correlation_id"],
        "turn_id": row["turn_id"],
        "connection_id": row["connection_id"],
        "recorded_at_utc": row["recorded_at_utc"],
        "mono_ns": row["mono_ns"],
        "logical_ms": row["logical_ms"],
        "state_changing": bool(row["state_changing"]),
        "payload": payload,
        "payload_sha256": row["payload_sha256"],
        "prev_event_hash": row["prev_event_hash"],
        "event_hash": row["event_hash"],
        "state_digest": row["state_digest"],
        "redaction": json.loads(row["redaction_json"]),
    }


def _read_connection(path: str | Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    if not resolved.is_file():
        raise TraceError(f"trace does not exist: {resolved}")
    try:
        db = sqlite3.connect(f"file:{resolved.as_posix()}?mode=ro", uri=True)
    except sqlite3.Error as exc:
        raise TraceError(f"cannot open trace read-only: {exc}") from exc
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def _read_events(db: sqlite3.Connection, session_id: str | None = None) -> list[sqlite3.Row]:
    if session_id:
        return list(
            db.execute("SELECT * FROM events WHERE session_id=? ORDER BY store_seq", (session_id,))
        )
    return list(db.execute("SELECT * FROM events ORDER BY store_seq"))


def verify_trace(path: str | Path, session_id: str | None = None) -> dict[str, Any]:
    db = _read_connection(path)
    rows = _read_events(db, session_id)
    checked = 0
    by_session: dict[str, int] = {}
    previous_hash: dict[str, str] = {}
    previous_store = 0
    try:
        for row in rows:
            checked += 1
            if int(row["schema_version"]) != SCHEMA_VERSION:
                raise TraceError(f"unsupported schema version at trace_seq {row['trace_seq']}")
            if int(row["store_seq"]) <= previous_store:
                raise TraceError(f"store_seq is not monotonic at {row['store_seq']}")
            previous_store = int(row["store_seq"])
            session = row["session_id"]
            expected_trace = by_session.get(session, 0) + 1
            if int(row["trace_seq"]) != expected_trace:
                raise TraceError(
                    f"trace_seq gap at session {session}: expected {expected_trace}, got {row['trace_seq']}"
                )
            by_session[session] = expected_trace
            payload = json.loads(row["payload_json"])
            if sha256(canonical_json(payload)) != row["payload_sha256"]:
                raise TraceError(f"payload digest mismatch at trace_seq {row['trace_seq']}")
            previous = previous_hash.get(session, ZERO_HASH)
            if row["prev_event_hash"] != previous:
                raise TraceError(f"hash-chain mismatch at trace_seq {row['trace_seq']}")
            record = row_to_record(row)
            supplied_hash = record.pop("event_hash")
            if sha256(canonical_json(record)) != supplied_hash:
                raise TraceError(f"event hash mismatch at trace_seq {row['trace_seq']}")
            previous_hash[session] = supplied_hash
            event_id_row = db.execute(
                "SELECT session_id,payload_sha256,store_seq FROM event_ids WHERE event_id=?",
                (row["event_id"],),
            ).fetchone()
            if (
                event_id_row is None
                or event_id_row["session_id"] != session
                or event_id_row["payload_sha256"] != row["payload_sha256"]
                or int(event_id_row["store_seq"]) != int(row["store_seq"])
            ):
                raise TraceError(f"event-id index mismatch at trace_seq {row['trace_seq']}")
        indexed = int(db.execute("SELECT COUNT(*) FROM event_ids").fetchone()[0])
        if session_id is None and indexed != checked:
            raise TraceError(f"event-id index count mismatch: {indexed} != {checked}")
        for sid, last_trace in by_session.items():
            session_row = db.execute(
                "SELECT state_digest,state_json FROM sessions WHERE session_id=?", (sid,)
            ).fetchone()
            if session_row is None:
                raise TraceError(f"missing session row for {sid}")
            if sha256(str(session_row["state_json"])) != session_row["state_digest"]:
                raise TraceError(f"session state digest mismatch for {sid}")
            final = db.execute(
                "SELECT state_digest FROM events WHERE session_id=? AND trace_seq=?",
                (sid, last_trace),
            ).fetchone()
            if final is None or final["state_digest"] != session_row["state_digest"]:
                raise TraceError(f"final session/event digest mismatch for {sid}")
        for artifact in db.execute("SELECT path,sha256,byte_length FROM artifacts"):
            artifact_path = (Path(path).resolve().parent / artifact["path"]).resolve()
            try:
                artifact_path.relative_to(Path(path).resolve().parent)
            except ValueError as exc:
                raise TraceError("artifact path escapes trace directory") from exc
            if not artifact_path.is_file():
                raise TraceError(f"artifact missing: {artifact['path']}")
            data = artifact_path.read_bytes()
            if len(data) != int(artifact["byte_length"]) or sha256(data) != artifact["sha256"]:
                raise TraceError(f"artifact digest mismatch: {artifact['path']}")
        return {
            "ok": True,
            "events": checked,
            "sessions": len(by_session),
            "last_store_seq": previous_store,
        }
    finally:
        db.close()


def replay_decision(path: str | Path, session_id: str | None = None) -> dict[str, Any]:
    verify_trace(path, session_id)
    db = _read_connection(path)
    rows = _read_events(db, session_id)
    sessions: dict[str, SessionState] = {}
    privacy_by_session = {
        str(row["session_id"]): str(row["privacy"])
        for row in db.execute("SELECT session_id,privacy FROM sessions")
    }
    compared = 0
    try:
        for row in rows:
            sid = row["session_id"]
            state = sessions.get(sid, SessionState(sid))
            payload = json.loads(row["payload_json"])
            event = DomainEvent(
                kind=row["kind"], payload=payload, state_changing=bool(row["state_changing"])
            )
            if event.state_changing:
                state = reduce_state(state, event)
                assert_invariants(state)
            expected = row["state_digest"]
            privacy = privacy_by_session.get(sid)
            if privacy not in {"full", "redacted", "digest_only"}:
                raise TraceError(f"invalid source privacy policy for session {sid}")
            actual = state.digest(privacy)
            if actual != expected:
                raise TraceError(
                    f"replay state digest mismatch at session {sid} trace_seq {row['trace_seq']}: {actual} != {expected}"
                )
            if int(row["state_version"]) != state.state_version:
                raise TraceError(
                    f"replay state version mismatch at session {sid} trace_seq {row['trace_seq']}"
                )
            sessions[sid] = state
            compared += 1
        return {
            "ok": True,
            "events": compared,
            "sessions": len(sessions),
            "final_digests": {
                sid: state.digest(privacy_by_session[sid]) for sid, state in sessions.items()
            },
        }
    finally:
        db.close()


def inspect_trace(
    path: str | Path,
    *,
    session_id: str | None = None,
    json_mode: bool = False,
    turns: bool = False,
    tools: bool = False,
    failures: bool = False,
) -> str | dict[str, Any]:
    db = _read_connection(path)
    try:
        rows = _read_events(db, session_id)
        selected_prefixes: list[str] = []
        if turns:
            selected_prefixes.extend(("turn.", "transcript.", "llm."))
        if tools:
            selected_prefixes.extend(("tool.", "effect."))
        if failures:
            selected_prefixes.extend(("provider.failure", "session.failed", "turn.failed"))
        if selected_prefixes:
            rows = [row for row in rows if str(row["kind"]).startswith(tuple(selected_prefixes))]
        if json_mode:
            return {"schema_version": 1, "events": [row_to_record(row) for row in rows]}
        lines = [f"Trace: {path}", f"Events: {len(rows)}"]
        for row in rows:
            payload = json.loads(row["payload_json"])
            lines.append(
                f"{row['trace_seq']:04d} {row['kind']:<32} v={row['state_version']:<3} {canonical_json(payload)[:180]}"
            )
        return "\n".join(lines)
    finally:
        db.close()


def export_trace(
    path: str | Path,
    out: str | Path,
    *,
    session_id: str | None = None,
    format_: str = "jsonl",
    privacy: str = "redacted",
) -> dict[str, Any]:
    if privacy not in {"full", "redacted", "digest_only"}:
        raise TraceError(f"invalid export privacy policy: {privacy}")
    db = _read_connection(path)
    output = Path(out)
    output.parent.mkdir(parents=True, exist_ok=True)
    try:
        rows = _read_events(db, session_id)
        source_policies = {
            str(row["privacy"])
            for row in db.execute(
                "SELECT privacy FROM sessions" + (" WHERE session_id=?" if session_id else ""),
                (session_id,) if session_id else (),
            )
        }
        rank = {"full": 0, "redacted": 1, "digest_only": 2}
        if any(rank[privacy] < rank.get(source, 99) for source in source_policies):
            raise TraceError("an export cannot restore information removed by source privacy")
        records = []
        for row in rows:
            record = row_to_record(row)
            record["source_event_hash"] = record.pop("event_hash")
            record["source_payload_sha256"] = record.pop("payload_sha256")
            record["payload"] = redact(record["payload"], privacy=privacy)
            record["export_privacy"] = privacy
            records.append(record)
        if format_ == "jsonl":
            output.write_text(
                "".join(canonical_json(record) + "\n" for record in records),
                encoding="utf-8",
            )
        elif format_ == "summary":
            counts: dict[str, int] = {}
            for record in records:
                kind = str(record["kind"])
                counts[kind] = counts.get(kind, 0) + 1
            output.write_text(
                json.dumps(
                    {
                        "schema_version": SCHEMA_VERSION,
                        "events": len(records),
                        "event_kinds": dict(sorted(counts.items())),
                        "privacy": privacy,
                    },
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
                encoding="utf-8",
            )
        else:
            raise TraceError(f"unsupported export format: {format_}")
        return {
            "ok": True,
            "exported": len(records),
            "out": str(output),
            "privacy": privacy,
            "format": format_,
        }
    finally:
        db.close()
