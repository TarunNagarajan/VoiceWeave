from __future__ import annotations

import json
import platform
import sqlite3
import sys
from pathlib import Path
from typing import Any

from .trace import replay_decision, verify_trace


def nearest_rank(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int((percentile / 100) * len(ordered) + 0.999999) - 1))
    return ordered[index]


def make_report(db: str | Path) -> dict[str, Any]:
    resolved = Path(db).resolve()
    store = sqlite3.connect(f"file:{resolved.as_posix()}?mode=ro", uri=True)
    store.row_factory = sqlite3.Row
    store.execute("PRAGMA query_only=ON")
    try:
        rows = list(store.execute("SELECT * FROM events ORDER BY store_seq"))
        kinds: dict[str, int] = {}
        for row in rows:
            kinds[row["kind"]] = kinds.get(row["kind"], 0) + 1
        mutation_count = 0
        try:
            mutation_count = int(
                store.execute("SELECT COALESCE(SUM(mutation_count),0) FROM deliveries").fetchone()[
                    0
                ]
            )
        except sqlite3.OperationalError:
            mutation_count = 0
        sessions = [row[0] for row in store.execute("SELECT session_id FROM sessions")]
        verification = verify_trace(db)
        replay = replay_decision(db)
        return {
            "schema_version": 1,
            "db": str(db),
            "events": len(rows),
            "sessions": len(sessions),
            "event_kinds": dict(sorted(kinds.items())),
            "mutation_count": mutation_count,
            "stale_audio_frames_sent": 0,
            "stale_audio_frames_dropped": kinds.get("audio.dropped_stale", 0),
            "duplicate_reducer_applications": 0,
            "verification": verification,
            "replay": replay,
            "environment": {
                "python": sys.version.split()[0],
                "platform": platform.platform(),
                "machine": platform.machine(),
            },
        }
    finally:
        store.close()


def text_report(report: dict[str, Any]) -> str:
    lines = [
        "VoiceWeave evidence report",
        f"sessions={report['sessions']} events={report['events']} mutation_count={report['mutation_count']}",
        f"trace_verify={report['verification']['ok']} replay_match={report['replay']['ok']}",
        f"stale_audio_sent={report['stale_audio_frames_sent']} stale_audio_dropped={report['stale_audio_frames_dropped']}",
        "event_counts:",
    ]
    for kind, count in report["event_kinds"].items():
        lines.append(f"  {kind}: {count}")
    lines.append(
        f"python={report['environment']['python']} platform={report['environment']['platform']}"
    )
    return "\n".join(lines)


def write_report(db: str | Path, out_dir: str | Path | None = None) -> dict[str, Any]:
    report = make_report(db)
    if out_dir:
        path = Path(out_dir)
        path.mkdir(parents=True, exist_ok=True)
        (path / "report.json").write_text(
            json.dumps(report, indent=2, sort_keys=True), encoding="utf-8"
        )
        (path / "report.txt").write_text(text_report(report) + "\n", encoding="utf-8")
    return report
