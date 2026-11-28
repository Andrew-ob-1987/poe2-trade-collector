import hashlib
import json

import pytest

from ggg_coverage import (
    EMPTY_ROOT,
    RAW_ROOT,
    validate_empty_marker,
)
from tests.fake_storage import FakeContainer


CHANGE_ID = 1743789600


def make_marker():
    return {
        "change_id": CHANGE_ID,
        "next_change_id": CHANGE_ID + 3600,
        "checked_at": "2025-04-05T00:00:00+00:00",
        "status": "empty_markets",
    }


def make_container(marker):
    path = f"{EMPTY_ROOT}/{CHANGE_ID}.json"
    payload = json.dumps(marker).encode("utf-8")

    return FakeContainer({path: payload})


def test_valid_marker():
    marker = make_marker()
    container = make_container(marker)

    result = validate_empty_marker(container, CHANGE_ID)

    assert result["change_id"] == CHANGE_ID
    assert result["status"] == "empty_markets"
    assert result["next_change_id"] == CHANGE_ID + 3600

    payload = container.blobs[result["blob"]]

    assert result["sha256"] == hashlib.sha256(
        payload
    ).hexdigest()


@pytest.mark.parametrize(
    "field,value",
    [
        ("change_id", CHANGE_ID + 3600),
        ("status", "unknown"),
        ("next_change_id", CHANGE_ID),
        ("next_change_id", CHANGE_ID + 1),
        ("checked_at", "invalid"),
        ("checked_at", "2025-04-05T00:00:00"),
        ("checked_at", "2025-01-01T00:00:00+00:00"),
        ("checked_at", "2099-01-01T00:00:00+00:00"),
    ],
)
def test_invalid_marker(field, value):
    marker = make_marker()
    marker[field] = value

    container = make_container(marker)

    with pytest.raises(ValueError):
        validate_empty_marker(container, CHANGE_ID)


def test_conflicting_raw_snapshot():
    container = make_container(make_marker())

    container.upload_blob(
        f"{RAW_ROOT}/{CHANGE_ID}.json",
        b"{}",
    )

    with pytest.raises(ValueError, match="Conflicting"):
        validate_empty_marker(container, CHANGE_ID)


def test_corrupt_marker():
    container = FakeContainer({
        f"{EMPTY_ROOT}/{CHANGE_ID}.json": b"invalid JSON"
    })

    with pytest.raises(ValueError):
        validate_empty_marker(container, CHANGE_ID)


def test_missing_marker():
    container = FakeContainer()

    with pytest.raises(FileNotFoundError):
        validate_empty_marker(container, CHANGE_ID)