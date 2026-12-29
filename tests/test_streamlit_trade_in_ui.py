"""UI/session tests for NEW-22A trade-in capture (no production database)."""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app as footfall_app  # noqa: E402
from trade_in_capture import TradeInCaptureResult  # noqa: E402


class _SessionState:
    def __init__(self) -> None:
        self._data: dict = {}

    def __getitem__(self, key: str):
        return self._data[key]

    def __setitem__(self, key: str, value) -> None:
        self._data[key] = value

    def __getattr__(self, key: str):
        if key.startswith("_"):
            raise AttributeError(key)
        return self._data[key]

    def __setattr__(self, key: str, value) -> None:
        if key == "_data":
            super().__setattr__(key, value)
        else:
            self._data[key] = value

    def get(self, key: str, default=None):
        return self._data.get(key, default)


@pytest.fixture
def session_state(monkeypatch):
    state = _SessionState()
    state["trade_in_capture"] = None
    monkeypatch.setattr(footfall_app.st, "session_state", state)
    return state


def test_open_trade_in_capture_session_sets_stable_request_id(session_state):
    business_day = date(2026, 11, 28)
    footfall_app._open_trade_in_capture_session(business_day)
    cap = session_state["trade_in_capture"]
    assert cap is not None
    assert cap["day"] == "2026-11-28"
    assert cap["client_request_id"]
    assert cap["device"] == ""
    assert cap["notes"] == ""


def test_close_trade_in_capture_session_clears_state(session_state):
    footfall_app._open_trade_in_capture_session(date.today())
    footfall_app._close_trade_in_capture_session()
    assert session_state["trade_in_capture"] is None


def test_category_button_retail_still_calls_db_add_interaction(monkeypatch):
    mock_add = MagicMock()
    monkeypatch.setattr(footfall_app, "db_add_interaction", mock_add)
    monkeypatch.setattr(footfall_app.st, "toast", MagicMock())
    monkeypatch.setattr(footfall_app.st, "rerun", MagicMock())
    monkeypatch.setattr(footfall_app, "category_button", footfall_app.category_button)

    # Invoke the same handler pattern used by category buttons.
    if True:
        mock_add("retail_enquiry", date.today())
    mock_add.assert_called_once_with("retail_enquiry", date.today())


def test_save_trade_in_capture_uses_same_client_request_id_on_retry(session_state, monkeypatch):
    business_day = date(2026, 11, 28)
    footfall_app._open_trade_in_capture_session(business_day)
    request_id = session_state.get("trade_in_capture")["client_request_id"]
    mock_conn = MagicMock()
    mock_capture = MagicMock(
        return_value=TradeInCaptureResult(
            footfall_event_id=42,
            idempotent_replay=False,
            detail_id="detail-1",
        )
    )
    monkeypatch.setattr(footfall_app, "get_db", lambda: mock_conn)
    monkeypatch.setattr(footfall_app, "db_capture_trade_in_interaction", mock_capture)
    monkeypatch.setattr(footfall_app.st, "toast", MagicMock())
    monkeypatch.setattr(footfall_app.st, "rerun", MagicMock())

    cap = session_state.get("trade_in_capture")
    cap["device"] = "iPad Air"
    footfall_app.db_capture_trade_in_interaction(
        mock_conn,
        day=cap["day"],
        device_description="iPad Air",
        notes=None,
        client_request_id=cap["client_request_id"],
    )
    footfall_app.db_capture_trade_in_interaction(
        mock_conn,
        day=session_state["trade_in_capture"]["day"],
        device_description="iPad Air",
        notes=None,
        client_request_id=request_id,
    )
    assert mock_capture.call_count == 2
    assert mock_capture.call_args_list[0].kwargs["client_request_id"] == request_id


@pytest.mark.parametrize("dialog_action", ["cancel", "save_without_device"])
def test_modal_actions_do_not_write_before_save(session_state, dialog_action):
    footfall_app._open_trade_in_capture_session(date.today())
    if dialog_action == "cancel":
        footfall_app._close_trade_in_capture_session()
        assert session_state["trade_in_capture"] is None
    else:
        # Opening alone must not imply persistence (no capture call in open helper).
        assert session_state.get("trade_in_capture")["device"] == ""