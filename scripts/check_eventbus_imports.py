#!/usr/bin/env python3
"""check_eventbus_imports.py — EventBus import guard.

Walks all .py files under services/, workers/, and shared/ (excluding
shared/core/eventbus/ itself) and reports any direct Redis or Kafka imports.
All application code must route through shared.core.eventbus — never through
the backend libraries directly.

Exit code:
  0 — no violations found
  1 — one or more violations found

Usage:
  python scripts/check_eventbus_imports.py
  pre-commit hook (pass_filenames: false)

The script uses __file__ to locate the repository root, so it can be run
from any working directory.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

# ── Configuration ─────────────────────────────────────────────────────────────

# Directories to scan, relative to the repository root.
SCAN_DIRS = ["services", "workers", "shared"]

# Exclude the EventBus layers — they are the canonical places for Redis imports.
# shared/eventbus/  — public re-export package (canonical path, Phase 0+)
# shared/core/eventbus/ — implementation layer (internal, Phase 0)
EXCLUDE_DIRS = [
    Path("shared") / "eventbus",
    Path("shared") / "core" / "eventbus",
    Path("services") / "social-api",   # hyphenated legacy dir, not a Python package
]

# Allow-list for infrastructure files that have a documented, intentional need to
# import Redis directly. Each entry must include a comment explaining WHY.
# New additions require a PR review comment justifying the exception.
ALLOWED_DIRECT_REDIS_FILES: dict[Path, str] = {
    Path("shared") / "core" / "rate_limiter.py":
        "Distributed token-bucket rate limiter backed by a Redis Lua eval. "
        "Uses Redis for atomic HMGET/HMSET operations, not for event streaming.",
    Path("shared") / "db" / "health.py":
        "DB health check helper — needs Redis ping for readiness probe.",
    Path("services") / "social_api" / "main.py":
        "FastAPI lifespan — creates the app-level Redis connection pool at startup. "
        "Infrastructure wiring, not event streaming.",
    Path("workers") / "tasks" / "token.py":
        "Token refresh worker — uses Redis for distributed locking (SET NX EX). "
        "Not event streaming; lock semantics require direct Redis access.",
    Path("services") / "social_webhook" / "main.py":
        "FastAPI lifespan — creates the app-level Redis connection pool at startup. "
        "Infrastructure wiring, not event streaming.",
    Path("services") / "social_webhook" / "validators" / "dedup.py":
        "Webhook dedup — atomic SET NX EX per message_id. "
        "Not event streaming; dedup semantics require direct Redis access.",
    Path("services") / "social_webhook" / "routers" / "meta.py":
        "Webhook fallback path — Redis client passed in from app.state for dedup. "
        "Direct import needed for type annotation only.",
    Path("workers") / "consumers" / "inbox_consumer.py":
        "EventBus consumer loop — uses Redis client for type annotation of the "
        "connection passed from app state. Not event streaming.",
    Path("services") / "ws_server" / "main.py":
        "Creates AsyncRedisManager for Socket.IO horizontal scaling — not event streaming. "
        "The Redis pub/sub channel routes emits across ws-server replicas via the "
        "socketio.AsyncRedisManager adapter; this is not EventBus stream consumption.",
    Path("workers") / "tasks" / "webhook_recovery.py":
        "Recovery worker — pings Redis directly to check health before processing "
        "webhook_buffer rows.  Not event streaming; health-check semantics require "
        "direct Redis access.  EventBus is used for the actual event publish.",
}

# Patterns that indicate a direct Redis or Kafka import.
VIOLATION_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"^\s*import\s+redis\b"),
    re.compile(r"^\s*from\s+redis\b"),
    re.compile(r"^\s*import\s+kafka\b"),
    re.compile(r"^\s*from\s+kafka\b"),
    re.compile(r"^\s*import\s+aiokafka\b"),
    re.compile(r"^\s*from\s+aiokafka\b"),
    re.compile(r"^\s*import\s+confluent_kafka\b"),
    re.compile(r"^\s*from\s+confluent_kafka\b"),
]


# ── Helpers ───────────────────────────────────────────────────────────────────


def find_repo_root() -> Path:
    """Return the repository root by walking up from __file__ until pyproject.toml is found."""
    candidate = Path(__file__).resolve().parent
    while candidate != candidate.parent:
        if (candidate / "pyproject.toml").exists():
            return candidate
        candidate = candidate.parent
    # Fallback: assume scripts/ is one level below root.
    return Path(__file__).resolve().parent.parent


def is_excluded(filepath: Path, repo_root: Path) -> bool:
    """Return True if *filepath* is in EXCLUDE_DIRS or ALLOWED_DIRECT_REDIS_FILES."""
    try:
        relative = filepath.relative_to(repo_root)
    except ValueError:
        return False
    # Exclude entire directories (e.g. the EventBus layer itself)
    for exclude in EXCLUDE_DIRS:
        try:
            relative.relative_to(exclude)
            return True
        except ValueError:
            continue
    # Exclude explicitly allow-listed files
    if relative in ALLOWED_DIRECT_REDIS_FILES:
        return True
    return False


def check_file(filepath: Path) -> list[tuple[int, str]]:
    """Return a list of (line_number, line_text) tuples for each violation in *filepath*."""
    violations: list[tuple[int, str]] = []
    try:
        text = filepath.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return violations

    for line_number, line in enumerate(text.splitlines(), start=1):
        for pattern in VIOLATION_PATTERNS:
            if pattern.match(line):
                violations.append((line_number, line))
                break  # one violation per line is enough
    return violations


def format_violation(filepath: Path, line_number: int, line: str) -> str:
    """Format a single violation as a human-readable string."""
    return (
        f"EVENTBUS_IMPORT_VIOLATION: {filepath}:{line_number}\n"
        f"  Direct Redis/Kafka import outside EventBus layer.\n"
        f"  Use 'from shared.eventbus import ...' instead.\n"
        f"  See shared/eventbus/__init__.py for the full public API.\n"
        f"  Offending line: {line.strip()}"
    )


# ── Main ──────────────────────────────────────────────────────────────────────


def main() -> int:
    """Run the import guard. Returns exit code (0 = clean, 1 = violations)."""
    repo_root = find_repo_root()
    total_violations = 0
    scanned_files = 0

    for scan_dir_name in SCAN_DIRS:
        scan_dir = repo_root / scan_dir_name
        if not scan_dir.is_dir():
            continue

        for py_file in sorted(scan_dir.rglob("*.py")):
            if is_excluded(py_file, repo_root):
                continue

            scanned_files += 1
            violations = check_file(py_file)

            for line_number, line in violations:
                total_violations += 1
                print(format_violation(py_file, line_number, line))  # noqa: T201

    if total_violations > 0:
        print(f"\n{total_violations} violation(s) found across {scanned_files} files.")  # noqa: T201
        return 1

    print(f"OK — no violations in {scanned_files} files.")  # noqa: T201
    return 0


if __name__ == "__main__":
    sys.exit(main())
