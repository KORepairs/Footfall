from __future__ import annotations

import threading
import uuid
from unittest.mock import patch

import os

import psycopg2
import pytest
from psycopg2.extras import RealDictCursor

from tests.conftest import app_undo_last, cleanup_footfall
from trade_in_capture import (
    TradeInCaptureError,
    db_capture_trade_in_interaction,
    find_capture_by_client_request_id,
    normalize_device_description,
    trade_in_undo_block_reason,
    verify_new22_schema,
)


def test_normalize_device_required():
    assert normalize_device_description("  iPad ") == "iPad"
    assert normalize_device_description("") == ""
    assert normalize_device_description("   ") == ""


def test_verify_new22_schema(pg_conn):
    with pg_conn.cursor() as cur:
        missing = verify_new22_schema(cur)
    assert missing == []


def test_valid_capture(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    result = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="NEW22A Test Device",
        notes="Optional note",
        client_request_id=client_id,
    )
    try:
        assert result.idempotent_replay is False
        assert result.footfall_event_id > 0

        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT category, source, day::text AS day FROM footfall WHERE id = %s",
                (result.footfall_event_id,),
            )
            footfall = cur.fetchone()
            assert footfall["category"] == "trade_in_enquiry"
            assert footfall["source"] == "front_counter"
            assert footfall["day"] == capture_day

            cur.execute(
                "SELECT device_description, notes, outcome, capture_client_request_id "
                "FROM trade_in_enquiry_details WHERE footfall_event_id = %s",
                (result.footfall_event_id,),
            )
            detail = cur.fetchone()
            assert detail["device_description"] == "NEW22A Test Device"
            assert detail["notes"] == "Optional note"
            assert detail["outcome"] is None
            assert detail["capture_client_request_id"] == client_id
    finally:
        cleanup_footfall(pg_conn, result.footfall_event_id)


def test_required_device_validation(pg_conn, capture_day):
    with pytest.raises(TradeInCaptureError, match="device_description"):
        db_capture_trade_in_interaction(
            pg_conn,
            day=capture_day,
            device_description="   ",
            client_request_id=str(uuid.uuid4()),
        )


def test_optional_notes_null(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    result = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="No notes device",
        notes=None,
        client_request_id=client_id,
    )
    try:
        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT notes FROM trade_in_enquiry_details WHERE footfall_event_id = %s",
                (result.footfall_event_id,),
            )
            assert cur.fetchone()["notes"] is None
    finally:
        cleanup_footfall(pg_conn, result.footfall_event_id)


def test_atomic_rollback_on_detail_failure(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*)::int AS c FROM footfall WHERE day = %s::date AND category = 'trade_in_enquiry'",
            (capture_day,),
        )
        before = cur.fetchone()["c"]

    with patch(
        "trade_in_capture.insert_opportunity_detail",
        side_effect=RuntimeError("simulated detail insert failure"),
    ):
        with pytest.raises(RuntimeError, match="simulated"):
            db_capture_trade_in_interaction(
                pg_conn,
                day=capture_day,
                device_description="Rollback test",
                client_request_id=client_id,
            )

    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*)::int AS c FROM footfall WHERE day = %s::date AND category = 'trade_in_enquiry'",
            (capture_day,),
        )
        after = cur.fetchone()["c"]
        assert after == before


def test_duplicate_request_replay(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    first = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="Replay device",
        client_request_id=client_id,
    )
    second = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="Replay device",
        client_request_id=client_id,
    )
    try:
        assert second.idempotent_replay is True
        assert second.footfall_event_id == first.footfall_event_id
        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*)::int AS c FROM footfall WHERE day = %s::date",
                (capture_day,),
            )
            details = find_capture_by_client_request_id(cur, client_id)
        assert details is not None
    finally:
        cleanup_footfall(pg_conn, first.footfall_event_id)


def test_concurrent_duplicate_requests(database_url, capture_day):
    client_id = str(uuid.uuid4())
    results: list = []
    errors: list[BaseException] = []
    barrier = threading.Barrier(2)

    def worker():
        conn = psycopg2.connect(database_url, cursor_factory=RealDictCursor)
        conn.autocommit = True
        try:
            barrier.wait(timeout=5)
            results.append(
                db_capture_trade_in_interaction(
                    conn,
                    day=capture_day,
                    device_description="Concurrent device",
                    client_request_id=client_id,
                )
            )
        except BaseException as err:  # noqa: BLE001 — test collector
            errors.append(err)
        finally:
            conn.close()

    t1 = threading.Thread(target=worker)
    t2 = threading.Thread(target=worker)
    t1.start()
    t2.start()
    t1.join(timeout=30)
    t2.join(timeout=30)

    assert not errors, errors
    assert len(results) == 2
    assert results[0].footfall_event_id == results[1].footfall_event_id
    assert any(r.idempotent_replay for r in results)

    conn = psycopg2.connect(database_url, cursor_factory=RealDictCursor)
    conn.autocommit = True
    try:
        cleanup_footfall(conn, results[0].footfall_event_id)
    finally:
        conn.close()


def test_safe_undo_opportunity_only(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    result = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="Undo safe",
        client_request_id=client_id,
    )
    with pg_conn.cursor() as cur:
        assert trade_in_undo_block_reason(cur, result.footfall_event_id) is None
    ok, block = app_undo_last(pg_conn, capture_day)
    assert ok is True
    assert block is None
    with pg_conn.cursor() as cur:
        cur.execute("SELECT 1 FROM footfall WHERE id = %s", (result.footfall_event_id,))
        assert cur.fetchone() is None


def test_undo_blocked_when_processed(pg_conn, capture_day):
    client_id = str(uuid.uuid4())
    result = db_capture_trade_in_interaction(
        pg_conn,
        day=capture_day,
        device_description="Undo blocked",
        client_request_id=client_id,
    )
    try:
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE trade_in_enquiry_details
                SET outcome = 'testing', updated_at = NOW()
                WHERE footfall_event_id = %s
                """,
                (result.footfall_event_id,),
            )
            block = trade_in_undo_block_reason(cur, result.footfall_event_id)
        assert block is not None
        assert "outcome" in block.lower() or "Mega Dash" in block
    finally:
        cleanup_footfall(pg_conn, result.footfall_event_id)