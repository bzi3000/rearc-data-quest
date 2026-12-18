import pytest

from ingestion.http import build_session


def test_session_sets_contact_user_agent():
    s = build_session("Jane Doe <jane@example.com>")
    assert s.headers["User-Agent"] == "Jane Doe <jane@example.com>"


def test_user_agent_without_contact_is_rejected():
    with pytest.raises(ValueError):
        build_session("python-requests")
