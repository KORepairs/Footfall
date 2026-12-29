import os
from collections.abc import Generator

import psycopg2
import pytest
from psycopg2.extras import RealDictCursor


@pytest.fixture(scope="session")
def database_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL") or os.environ.get("FOOTFALL_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL or FOOTFALL_TEST_DATABASE_URL for write tests.")
    if os.environ.get("NODE_ENV") == "production" or os.environ.get("RAILWAY_ENVIRONMENT"):
        pytest.fail("Refusing to run write tests in a production environment.")
    return url


@pytest.fixture
def pg_conn(database_url: str) -> Generator:
    conn = psycopg2.connect(database_url, cursor_factory=RealDictCursor)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            missing = []
            cur.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'trade_in_enquiry_details'
                """,
            )
            cols = {r["column_name"] for r in cur.fetchall()}
            if "capture_client_request_id" not in cols:
                missing.append("capture_client_request_id")
            if missing:
                pytest.skip(f"Database missing NEW-22 columns: {missing}")
        yield conn
    finally:
        conn.close()


@pytest.fixture
def capture_day() -> str:
    return "2026-11-28"


def cleanup_footfall(conn, footfall_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM footfall WHERE id = %s", (footfall_id,))


def app_undo_last(pg_conn, capture_day):
    """Integration helper mirroring app undo for trade-in rows."""
    from trade_in_capture import trade_in_undo_block_reason

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT id, category FROM footfall
            WHERE day = %s::date AND source = 'front_counter' AND category = 'trade_in_enquiry'
            ORDER BY id DESC LIMIT 1
            """,
            (capture_day,),
        )
        row = cur.fetchone()
        if not row:
            return False, None
        block = trade_in_undo_block_reason(cur, int(row["id"]))
        if block:
            return False, block
        cur.execute("DELETE FROM footfall WHERE id = %s", (row["id"],))
    return True, None