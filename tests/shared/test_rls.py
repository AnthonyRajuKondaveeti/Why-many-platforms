"""test_rls.py — Row-Level Security cross-tenant isolation tests.

These tests verify that the PostgreSQL RLS policies in migration 001
correctly prevent one tenant from reading another tenant's data.

Test strategy: savepoint isolation
────────────────────────────────────
PostgreSQL SET LOCAL scopes a parameter to the current subtransaction.
When ROLLBACK TO SAVEPOINT is executed, any SET LOCAL that was issued
AFTER the savepoint was created is reverted. We exploit this property to:

  1. BEGIN (outer transaction — rolled back on teardown, no data persists)
  2. SET LOCAL app.current_org_id = org_a
  3. INSERT test data for org_a (visible to the app, filtered by RLS)
  4. SAVEPOINT isolation_check
  5. SET LOCAL app.current_org_id = org_b (overrides within this subtransaction)
  6. SELECT — RLS predicate filters to org_b, so org_a rows are invisible
  7. ROLLBACK TO SAVEPOINT isolation_check (restores org_a context)
  8. ROLLBACK (outer) — discards all test data

This approach requires no committed data, works against the live migrated
schema, and is completely self-cleaning.

Tables covered
──────────────
• connected_accounts — standard CRUD RLS
• audit_log          — append-only RLS (SELECT + INSERT only)
• leads              — append-only RLS (SELECT + INSERT only)

All three use the same RLS predicate:
  USING (org_id = current_setting('app.current_org_id', true)::uuid)
"""

import uuid

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.asyncio


# ── Helpers ───────────────────────────────────────────────────────────────────

async def _set_org(conn, org_id: uuid.UUID) -> None:
    """Set the RLS context to *org_id* for the current (sub)transaction."""
    await conn.execute(
        text("SET LOCAL app.current_org_id = :oid"),
        {"oid": str(org_id)},
    )


async def _count(conn, table: str, org_id: uuid.UUID) -> int:
    """Return the count of rows with org_id = *org_id* from *table*.

    Because RLS is active, the database applies the org filter on top of
    whatever WHERE clause we supply. If RLS is working correctly, a
    connection whose app.current_org_id is set to org_b will see 0 rows
    even when the WHERE clause explicitly asks for org_a rows.
    """
    result = await conn.execute(
        text(f"SELECT COUNT(*) FROM {table} WHERE org_id = :oid"),  # noqa: S608
        {"oid": str(org_id)},
    )
    return result.scalar()


# ── Tests ─────────────────────────────────────────────────────────────────────

async def test_connected_accounts_rls_isolation(db_connection, make_org_id, make_user_id):
    """org_b cannot read connected_account rows owned by org_a."""
    org_a = make_org_id("rls-test-org-a")
    org_b = make_org_id("rls-test-org-b")
    user_id = make_user_id("rls-test-user")

    conn = db_connection

    # ── Org A: insert a connected account ────────────────────────────────────
    await _set_org(conn, org_a)

    await conn.execute(text("""
        INSERT INTO connected_accounts
            (org_id, user_id, platform, platform_user_id,
             access_token_enc, refresh_token_enc)
        VALUES
            (:org_id, :user_id, 'instagram', 'acme_insta_123',
             :tok, :tok)
    """), {
        "org_id": str(org_a),
        "user_id": str(user_id),
        # Dummy BYTEA — real tokens are AES-256-GCM ciphertext
        "tok": b"\xde\xad\xbe\xef\x00\x01\x02\x03",
    })

    # Sanity: org_a can read its own row
    count_a_as_a = await _count(conn, "connected_accounts", org_a)
    assert count_a_as_a == 1, (
        f"Setup error: org_a should see 1 row, got {count_a_as_a}"
    )

    # ── Switch to org_b via savepoint ────────────────────────────────────────
    await conn.execute(text("SAVEPOINT rls_isolation"))
    await _set_org(conn, org_b)

    # org_b must NOT see org_a's row
    count_a_as_b = await _count(conn, "connected_accounts", org_a)
    assert count_a_as_b == 0, (
        f"RLS FAILURE: org_b can read {count_a_as_b} connected_account row(s) "
        f"owned by org_a. Policy: "
        f"USING (org_id = current_setting('app.current_org_id', true)::uuid)"
    )

    # org_b sees zero rows total (it has no data)
    count_b_total = await _count(conn, "connected_accounts", org_b)
    assert count_b_total == 0

    # ── Restore org_a context ────────────────────────────────────────────────
    await conn.execute(text("ROLLBACK TO SAVEPOINT rls_isolation"))

    # After rollback, org_a context is restored — row is visible again
    count_a_restored = await _count(conn, "connected_accounts", org_a)
    assert count_a_restored == 1, (
        "Post-savepoint-rollback: org_a should still see its row "
        f"(got {count_a_restored}). SET LOCAL must roll back with SAVEPOINT."
    )

    # Outer transaction rolls back in db_connection fixture teardown.


async def test_audit_log_rls_isolation(db_connection, make_org_id, make_user_id):
    """org_b cannot read audit_log rows owned by org_a (append-only table)."""
    org_a = make_org_id("audit-rls-org-a")
    org_b = make_org_id("audit-rls-org-b")
    user_id = make_user_id("audit-rls-user")

    conn = db_connection

    await _set_org(conn, org_a)

    await conn.execute(text("""
        INSERT INTO audit_log (org_id, user_id, action, entity_type, entity_id, diff)
        VALUES (:org_id, :user_id, 'create', 'post', :entity_id, '{}')
    """), {
        "org_id": str(org_a),
        "user_id": str(user_id),
        "entity_id": str(uuid.uuid4()),
    })

    count_a_as_a = await _count(conn, "audit_log", org_a)
    assert count_a_as_a == 1

    await conn.execute(text("SAVEPOINT audit_rls"))
    await _set_org(conn, org_b)

    count_a_as_b = await _count(conn, "audit_log", org_a)
    assert count_a_as_b == 0, (
        f"RLS FAILURE on audit_log: org_b sees {count_a_as_b} row(s) "
        f"owned by org_a."
    )

    await conn.execute(text("ROLLBACK TO SAVEPOINT audit_rls"))


async def test_leads_rls_isolation(db_connection, make_org_id, make_user_id):
    """org_b cannot read leads owned by org_a (append-only table)."""
    org_a = make_org_id("leads-rls-org-a")
    org_b = make_org_id("leads-rls-org-b")

    conn = db_connection

    await _set_org(conn, org_a)

    await conn.execute(text("""
        INSERT INTO leads (org_id, intent_score)
        VALUES (:org_id, 85)
    """), {"org_id": str(org_a)})

    count_a_as_a = await _count(conn, "leads", org_a)
    assert count_a_as_a == 1

    await conn.execute(text("SAVEPOINT leads_rls"))
    await _set_org(conn, org_b)

    count_a_as_b = await _count(conn, "leads", org_a)
    assert count_a_as_b == 0, (
        f"RLS FAILURE on leads: org_b sees {count_a_as_b} row(s) owned by org_a."
    )

    await conn.execute(text("ROLLBACK TO SAVEPOINT leads_rls"))


async def test_audit_log_update_is_silently_blocked(db_connection, make_org_id, make_user_id):
    """UPDATE on audit_log affects 0 rows — no UPDATE policy exists.

    The audit_log has only SELECT + INSERT RLS policies. With FORCE ROW
    LEVEL SECURITY, an UPDATE from the app account that would normally
    match a row by PK will match 0 rows because the implicit UPDATE policy
    (which doesn't exist) would need to pass. PostgreSQL treats missing
    policies as DENY, so the UPDATE is a silent no-op.
    """
    org_a = make_org_id("audit-immutable-org")
    user_id = make_user_id("audit-immutable-user")
    entity_id = uuid.uuid4()

    conn = db_connection

    await _set_org(conn, org_a)

    await conn.execute(text("""
        INSERT INTO audit_log (org_id, user_id, action, entity_type, entity_id, diff)
        VALUES (:org_id, :user_id, 'create', 'lead', :entity_id, '{"data": {"x": 1}}')
    """), {
        "org_id": str(org_a),
        "user_id": str(user_id),
        "entity_id": str(entity_id),
    })

    # Attempt to UPDATE the audit log row — should affect 0 rows
    result = await conn.execute(text("""
        UPDATE audit_log
        SET diff = '{"tampered": true}'
        WHERE entity_id = :entity_id AND org_id = :org_id
    """), {"entity_id": str(entity_id), "org_id": str(org_a)})

    rows_updated = result.rowcount
    assert rows_updated == 0, (
        f"Audit log immutability FAILURE: UPDATE affected {rows_updated} row(s). "
        "The audit_log table must have no UPDATE RLS policy so all UPDATEs "
        "from the app account are silently no-ops."
    )

    # Verify the original diff is still intact
    row = await conn.execute(text("""
        SELECT diff FROM audit_log WHERE entity_id = :eid AND org_id = :oid
    """), {"eid": str(entity_id), "oid": str(org_a)})
    diff = row.scalar()
    assert diff == {"data": {"x": 1}}, (
        f"Audit log diff was mutated despite UPDATE returning 0 rows: {diff}"
    )
