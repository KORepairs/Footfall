"""
NEW-22A: Streamlit trade-in opportunity capture (direct PostgreSQL).

Mirrors Mega Dash captureTradeInInteraction for new Quick Log captures only.
Legacy bare-row attachment (footfall_event_id) is not used by the iPad UI.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

FOOTFALL_SOURCE = "front_counter"
TRADE_IN_CATEGORY = "trade_in_enquiry"


class TradeInCaptureError(Exception):
    """Validation or business rule failure before persistence."""


@dataclass(frozen=True)
class TradeInCaptureResult:
    footfall_event_id: int
    idempotent_replay: bool
    detail_id: str


def resolve_footfall_timestamps_for_day(_day: str) -> tuple[str, datetime]:
    """Align with Mega Dash resolveFootfallTimestampsForDay (UTC now)."""
    now = datetime.now(timezone.utc)
    ts_naive = now.strftime("%Y-%m-%d %H:%M:%S.%f")[:26]
    return ts_naive, now


def normalize_device_description(value: str) -> str:
    return (value or "").strip()


def find_capture_by_client_request_id(
    cur: PgCursor,
    client_request_id: str,
) -> Optional[dict[str, Any]]:
    cur.execute(
        """
        SELECT *
        FROM trade_in_enquiry_details
        WHERE capture_client_request_id = %s
        """,
        (client_request_id,),
    )
    row = cur.fetchone()
    if not row:
        return None
    return dict(row)


def verify_new22_schema(cur: PgCursor) -> list[str]:
    """Read-only schema compatibility check for migrations 115/116."""
    missing: list[str] = []
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'trade_in_enquiry_details'
        """,
    )
    cols = {r["column_name"] for r in cur.fetchall()}
    for required in (
        "recorded_by_display_name",
        "capture_client_request_id",
        "device_description",
        "outcome",
        "notes",
    ):
        if required not in cols:
            missing.append(f"trade_in_enquiry_details.{required}")
    cur.execute(
        """
        SELECT 1
        FROM pg_indexes
        WHERE schemaname = 'public'
          AND indexname = 'idx_trade_in_enquiry_details_capture_request'
        """,
    )
    if cur.fetchone() is None:
        missing.append("index idx_trade_in_enquiry_details_capture_request")
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'footfall'
          AND column_name = 'interaction_time'
        """,
    )
    if cur.fetchone() is None:
        missing.append("footfall.interaction_time")
    return missing


def insert_opportunity_detail(
    cur: PgCursor,
    *,
    footfall_event_id: int,
    device_description: str,
    notes: Optional[str],
    recorded_by_display_name: Optional[str],
    capture_client_request_id: Optional[str],
) -> str:
    detail_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    cur.execute(
        """
        INSERT INTO trade_in_enquiry_details (
            id, footfall_event_id, device_description, condition_notes, outcome,
            offer_amount, purchase_amount, not_bought_reason, notes,
            recorded_by_display_name, capture_client_request_id, created_at, updated_at
        ) VALUES (
            %s, %s, %s, NULL, NULL, NULL, NULL, NULL, %s,
            %s, %s, %s, %s
        )
        RETURNING id
        """,
        (
            detail_id,
            footfall_event_id,
            device_description,
            notes,
            recorded_by_display_name,
            capture_client_request_id,
            now,
            now,
        ),
    )
    row = cur.fetchone()
    return str(row["id"])


def _replay_from_client_request(
    conn: PgConnection,
    client_request_id: str,
) -> Optional[TradeInCaptureResult]:
    with conn.cursor() as cur:
        existing = find_capture_by_client_request_id(cur, client_request_id)
    if not existing:
        return None
    return TradeInCaptureResult(
        footfall_event_id=int(existing["footfall_event_id"]),
        idempotent_replay=True,
        detail_id=str(existing["id"]),
    )


def db_capture_trade_in_interaction(
    conn: PgConnection,
    *,
    day: str,
    device_description: str,
    notes: Optional[str] = None,
    client_request_id: Optional[str] = None,
    recorded_by_display_name: Optional[str] = None,
    source: str = FOOTFALL_SOURCE,
) -> TradeInCaptureResult:
    """
    Atomically create footfall + trade_in_enquiry_details, with idempotent replay.
    """
    device = normalize_device_description(device_description)
    if not device:
        raise TradeInCaptureError("device_description is required")

    client_id = (client_request_id or "").strip() or None
    if client_id:
        replay = _replay_from_client_request(conn, client_id)
        if replay:
            return replay

    try:
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            try:
                event_group_id = str(uuid.uuid4())
                ts_naive, interaction_time = resolve_footfall_timestamps_for_day(day)
                cur.execute(
                    """
                    INSERT INTO footfall (
                        ts, interaction_time, type, day, count, category, source, event_group_id
                    ) VALUES (
                        %s::timestamp, %s::timestamptz, 'total', %s::date, 1, %s, %s, %s::uuid
                    )
                    RETURNING id
                    """,
                    (
                        ts_naive,
                        interaction_time,
                        day,
                        TRADE_IN_CATEGORY,
                        source,
                        event_group_id,
                    ),
                )
                footfall_row = cur.fetchone()
                if not footfall_row:
                    raise TradeInCaptureError("Footfall insert did not return id")
                footfall_id = int(footfall_row["id"])

                detail_id = insert_opportunity_detail(
                    cur,
                    footfall_event_id=footfall_id,
                    device_description=device,
                    notes=(notes or "").strip() or None,
                    recorded_by_display_name=recorded_by_display_name,
                    capture_client_request_id=client_id,
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
        return TradeInCaptureResult(
            footfall_event_id=footfall_id,
            idempotent_replay=False,
            detail_id=detail_id,
        )
    except Exception as err:
        if client_id and getattr(err, "pgcode", None) == "23505":
            replay = _replay_from_client_request(conn, client_id)
            if replay:
                return replay
        raise


def _trade_in_detail_processing_state(detail: dict[str, Any]) -> tuple[bool, str]:
    """Return (safe_to_undo, block_reason)."""
    outcome = detail.get("outcome")
    if outcome is not None and str(outcome).strip() != "":
        return False, (
            "This trade-in has an outcome recorded in Mega Dash and cannot be undone from the iPad. "
            "Use Front Counter if you need to correct it."
        )
    if detail.get("offer_amount") is not None:
        return False, "This trade-in has an offer amount recorded and cannot be undone from the iPad."
    if detail.get("purchase_amount") is not None:
        return False, "This trade-in has a purchase amount recorded and cannot be undone from the iPad."
    if detail.get("not_bought_reason") is not None:
        return False, "This trade-in has been processed and cannot be undone from the iPad."
    return True, ""


def trade_in_undo_block_reason(cur: PgCursor, footfall_event_id: int) -> Optional[str]:
    """
    If the trade-in footfall row must not be removed by Streamlit undo, return a user message.
    """
    cur.execute(
        """
        SELECT *
        FROM trade_in_enquiry_details
        WHERE footfall_event_id = %s
        """,
        (footfall_event_id,),
    )
    detail = cur.fetchone()
    if not detail:
        return None
    safe, reason = _trade_in_detail_processing_state(dict(detail))
    if safe:
        return None
    return reason


def delete_trade_in_capture_pair(cur: PgCursor, footfall_event_id: int) -> None:
    """Delete footfall row; details removed via ON DELETE CASCADE when present."""
    block = trade_in_undo_block_reason(cur, footfall_event_id)
    if block:
        raise TradeInCaptureError(block)
    cur.execute("DELETE FROM footfall WHERE id = %s", (footfall_event_id,))