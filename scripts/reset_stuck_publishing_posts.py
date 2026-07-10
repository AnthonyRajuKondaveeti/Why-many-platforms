"""Reset posts stranded in PUBLISHING status due to missing linkedin/whatsapp connectors.

Before migration 020 (the _get_connector fix), any post scheduled for the
linkedin or whatsapp platforms would progress to PUBLISHING status and then
strand there permanently because _get_connector() raised ValueError for those
platforms.  The ValueError was raised AFTER the status was committed to
PUBLISHING (the point of no return), so the task failure left the post with
no final status update.

This script resets those posts to SCHEDULED so the beat will re-dispatch
them.  It is safe to run after deploying the connector fix; posts will be
dispatched normally on the next beat tick.

The posts table has FORCE ROW LEVEL SECURITY.  This script iterates over
the tenants table (no RLS) and sets the RLS context per org, so it does
NOT require BYPASSRLS on the connecting role.

Usage:
    # Preview (no writes):
    DATABASE_URL=postgresql+asyncpg://... python scripts/reset_stuck_publishing_posts.py --dry-run

    # Apply:
    DATABASE_URL=postgresql+asyncpg://... python scripts/reset_stuck_publishing_posts.py
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

_PLATFORMS = ("linkedin", "whatsapp")

# Platforms as a literal SQL fragment — avoids SQLAlchemy IN-tuple binding edge cases.
_PLATFORM_SQL = "('linkedin', 'whatsapp')"


async def _run(dry_run: bool) -> None:
    database_url = os.environ.get("DATABASE_URL", "").strip()
    if not database_url:
        sys.exit("DATABASE_URL environment variable is not set")

    engine = create_async_engine(database_url, pool_size=1, max_overflow=0)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    total_orgs_scanned = 0
    total_posts_reset = 0

    try:
        # ── Step 1: collect all org IDs from tenants (no RLS on tenants table) ─
        async with session_factory() as session:
            result = await session.execute(text("SELECT id FROM tenants ORDER BY created_at"))
            org_ids: list[str] = [str(row[0]) for row in result.fetchall()]

        print(f"[info] Scanning {len(org_ids)} tenant(s) for stranded PUBLISHING posts "
              f"on platforms {_PLATFORMS}")

        # ── Step 2: per-org scan + reset ──────────────────────────────────────
        for org_id in org_ids:
            total_orgs_scanned += 1

            async with session_factory() as session:
                # SET LOCAL app.current_org_id satisfies the RLS policy on posts.
                await session.execute(
                    text("SET LOCAL app.current_org_id = :org_id"),
                    {"org_id": org_id},
                )

                count_result = await session.execute(
                    text(
                        f"SELECT COUNT(*) FROM posts "  # noqa: S608 (not user-supplied)
                        f"WHERE status = 'publishing' AND platform IN {_PLATFORM_SQL}"
                    )
                )
                count = int(count_result.scalar() or 0)

                if count == 0:
                    continue

                print(f"[found] org={org_id}: {count} stranded post(s)")

                if dry_run:
                    total_posts_reset += count
                    print(f"[dry-run] Would reset {count} post(s) to SCHEDULED")
                    continue

                await session.execute(
                    text(
                        f"UPDATE posts "  # noqa: S608
                        f"SET status = 'scheduled', "
                        f"    scheduled_for = NOW(), "
                        f"    last_error = 'reset_unsupported_platform' "
                        f"WHERE status = 'publishing' AND platform IN {_PLATFORM_SQL}"
                    )
                )
                await session.commit()
                total_posts_reset += count
                print(f"[reset] org={org_id}: reset {count} post(s) to SCHEDULED")

    finally:
        await engine.dispose()

    action = "Would reset" if dry_run else "Reset"
    print(
        f"\n[summary] {action} {total_posts_reset} post(s) "
        f"across {total_orgs_scanned} tenant(s)"
    )
    if dry_run:
        print("[summary] Re-run without --dry-run to apply changes")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would change without writing to the database",
    )
    args = parser.parse_args()
    asyncio.run(_run(dry_run=args.dry_run))
