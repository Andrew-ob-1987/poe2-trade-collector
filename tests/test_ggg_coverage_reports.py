import hashlib
import json

import pytest

from ggg_coverage import (
    COVERAGE_ROOT,
    save_coverage_report,
)
from tests.fake_storage import FakeContainer


def make_report():
    return {
        "coverage_version": 2,
        "read_only": True,
        "scanned_at": "2026-11-28T05:00:00+00:00",
        "summary": {
            "expected_hours": 24,
            "raw_hours": 24,
        },
        "issues": [],
    }


def test_save_report():
    container = FakeContainer()
    report = make_report()

    result = save_coverage_report(container, report)

    assert result["status"] == "saved"
    assert len(container.blobs) == 2

    for key in ("history_blob", "latest_blob"):
        payload = container.blobs[result[key]]

        assert json.loads(payload) == report
        assert len(payload) == result["size_bytes"]
        assert hashlib.sha256(payload).hexdigest() == result["sha256"]


def test_preserve_historical_reports():
    container = FakeContainer()

    first = make_report()
    first_result = save_coverage_report(container, first)

    second = make_report()
    second["scanned_at"] = "2026-11-28T06:00:00+00:00"
    second_result = save_coverage_report(container, second)

    assert len(container.blobs) == 3
    assert first_result["history_blob"] != second_result["history_blob"]

    assert json.loads(
        container.blobs[first_result["history_blob"]]
    ) == first

    assert json.loads(
        container.blobs[f"{COVERAGE_ROOT}/latest.json"]
    ) == second


@pytest.mark.parametrize(
    "field,value",
    [
        ("coverage_version", 1),
        ("read_only", False),
        ("scanned_at", "2026-11-28T05:00:00"),
        ("scanned_at", "invalid"),
    ],
)
def test_reject_invalid_report(field, value):
    container = FakeContainer()
    report = make_report()
    report[field] = value

    with pytest.raises(ValueError):
        save_coverage_report(container, report)

    assert container.blobs == {}


def test_unique_history_paths():
    container = FakeContainer()
    report = make_report()

    first = save_coverage_report(container, report)
    second = save_coverage_report(container, report)

    assert first["history_blob"] != second["history_blob"]
    assert len(container.blobs) == 3