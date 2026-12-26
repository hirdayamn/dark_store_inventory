"""AI-ops copilot: analyzes structured JSON logs to answer operational questions.

Reads newline-delimited JSON log records (one per line) from a file or stdin,
and answers questions like *"why did checkout errors spike at 20:03?"* by
correlating errors across services via correlation IDs.

Usage:
    python services/ai_ops/copilot.py analyze logs.jsonl
    python services/ai_ops/copilot.py trace <correlation_id> logs.jsonl
    cat logs.jsonl | python services/ai_ops/copilot.py analyze -
"""

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional


def load_logs(path: str) -> List[Dict[str, Any]]:
    """Load newline-delimited JSON log records from path ('-' for stdin)."""
    records: List[Dict[str, Any]] = []
    source = sys.stdin if path == "-" else open(path, "r", encoding="utf-8")
    try:
        for line in source:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue  # skip malformed lines
    finally:
        if source is not sys.stdin:
            source.close()
    return records


def parse_ts(ts: str) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp string into a datetime."""
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def analyze(records: List[Dict[str, Any]]) -> str:
    """Produce an operational summary from log records.

    Groups errors by service and minute, identifies the worst spike window,
    and traces the correlated request IDs involved.
    """
    if not records:
        return "No log records found."

    # Group records by service.
    by_service: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    errors: List[Dict[str, Any]] = []
    for r in records:
        svc = r.get("service", "-")
        by_service[svc].append(r)
        if r.get("level") in ("ERROR", "WARNING"):
            errors.append(r)

    # Count requests per service per minute.
    per_minute: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for r in records:
        svc = r.get("service", "-")
        ts = parse_ts(r.get("timestamp", ""))
        if ts:
            minute = ts.strftime("%Y-%m-%d %H:%M")
            per_minute[svc][minute] += 1

    # Find the busiest error minute across all services.
    error_minutes: Dict[str, int] = defaultdict(int)
    for r in errors:
        ts = parse_ts(r.get("timestamp", ""))
        if ts:
            minute = ts.strftime("%Y-%m-%d %H:%M")
            error_minutes[minute] += 1

    lines: List[str] = []
    lines.append("=== AI-ops Log Analysis ===")
    lines.append(f"Total records: {len(records)}")
    lines.append(f"Services seen: {', '.join(sorted(by_service.keys()))}")
    lines.append(f"Error/WARNING records: {len(errors)}")

    if error_minutes:
        worst_minute = max(error_minutes, key=error_minutes.get)
        worst_count = error_minutes[worst_minute]
        lines.append(
            f"\nWorst error minute: {worst_minute} ({worst_count} error records)"
        )

        # Show which services contributed to that minute.
        svc_in_minute: Dict[str, int] = defaultdict(int)
        for r in errors:
            ts = parse_ts(r.get("timestamp", ""))
            if ts and ts.strftime("%Y-%m-%d %H:%M") == worst_minute:
                svc_in_minute[r.get("service", "-")] += 1
        lines.append("  Contributors:")
        for svc, count in sorted(svc_in_minute.items(), key=lambda x: -x[1]):
            lines.append(f"    - {svc}: {count}")

        # Trace correlation IDs present in that worst minute.
        corr_ids = [
            r.get("correlation_id")
            for r in errors
            if r.get("correlation_id")
            and r.get("correlation_id") != "-"
            and parse_ts(r.get("timestamp", ""))
            and parse_ts(r.get("timestamp", "")).strftime("%Y-%m-%d %H:%M") == worst_minute
        ]
        if corr_ids:
            unique = sorted(set(corr_ids))
            lines.append(f"  Correlation IDs involved: {', '.join(unique[:10])}")
            if len(unique) > 10:
                lines.append(f"    ... and {len(unique) - 10} more")

    # Per-service error breakdown.
    lines.append("\nPer-service errors:")
    for svc in sorted(by_service.keys()):
        svc_errors = [r for r in errors if r.get("service") == svc]
        lines.append(f"  {svc}: {len(svc_errors)} errors")
        if svc_errors:
            # Top error messages.
            msgs: Dict[str, int] = defaultdict(int)
            for r in svc_errors:
                msgs[r.get("message", "-")] += 1
            top = sorted(msgs.items(), key=lambda x: -x[1])[:3]
            for msg, cnt in top:
                lines.append(f"    - '{msg}' x{cnt}")

    lines.append("\n=== Recommendation ===")
    if error_minutes:
        lines.append(
            "Investigate the worst minute above: check the correlated services and "
            "correlation IDs. Look for the earliest ERROR record for each correlation "
            "ID — that is likely the root cause; later errors in other services are "
            "likely downstream cascades."
        )
    else:
        lines.append("No errors detected in the log window.")

    return "\n".join(lines)


def trace(records: List[Dict[str, Any]], correlation_id: str) -> str:
    """Trace a single request across services by correlation ID."""
    related = [
        r for r in records if r.get("correlation_id") == correlation_id
    ]
    if not related:
        return f"No records found for correlation ID: {correlation_id}"

    # Sort by timestamp.
    def sort_key(r):
        ts = parse_ts(r.get("timestamp", ""))
        return ts or datetime.min.replace(tzinfo=timezone.utc)

    related.sort(key=sort_key)

    lines: List[str] = []
    lines.append(f"=== Trace: {correlation_id} ===")
    lines.append(f"Spans: {len(related)}")
    for r in related:
        svc = r.get("service", "-")
        level = r.get("level", "-")
        msg = r.get("message", "-")
        ts = r.get("timestamp", "-")
        lines.append(f"  [{ts}] {svc:12s} {level:8s} {msg}")
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if not argv:
        print(__doc__)
        return 1

    command = argv[0]

    if command == "analyze":
        path = argv[1] if len(argv) > 1 else "-"
        records = load_logs(path)
        print(analyze(records))
        return 0

    if command == "trace":
        if len(argv) < 3:
            print("Usage: copilot.py trace <correlation_id> <logfile>")
            return 1
        correlation_id = argv[1]
        path = argv[2]
        records = load_logs(path)
        print(trace(records, correlation_id))
        return 0

    print(f"Unknown command: {command}")
    print(__doc__)
    return 1


if __name__ == "__main__":
    sys.exit(main())
