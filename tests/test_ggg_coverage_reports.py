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

def test_older_report_does_not_replace_latest():
    container = FakeContainer()

    newer = make_report()
    newer["scanned_at"] = "2026-11-28T06:00:00+00:00"

    older = make_report()
    older["scanned_at"] = "2026-11-28T05:00:00+00:00"

    save_coverage_report(container, newer)
    save_coverage_report(container, older)

    latest = json.loads(
        container.blobs[f"{COVERAGE_ROOT}/latest.json"]
    )

    assert latest == newer


def test_older_report_preserved_in_history():
    container = FakeContainer()

    newer = make_report()
    newer["scanned_at"] = "2026-11-28T06:00:00+00:00"

    older = make_report()
    older["scanned_at"] = "2026-11-28T05:00:00+00:00"

    save_coverage_report(container, newer)
    result = save_coverage_report(container, older)

    assert json.loads(
        container.blobs[result["history_blob"]]
    ) == older

    assert len(container.blobs) == 3

from azure.core.exceptions import ResourceModifiedError


LATEST_PATH = f"{COVERAGE_ROOT}/latest.json"


def test_equal_timestamp_preserves_latest():
    container = FakeContainer()

    first = make_report()
    second = make_report()
    second["summary"]["raw_hours"] = 23

    first_result = save_coverage_report(container, first)
    second_result = save_coverage_report(container, second)

    assert first_result["latest_updated"] is True
    assert second_result["latest_updated"] is False
    assert json.loads(container.blobs[LATEST_PATH]) == first
    assert len(container.blobs) == 3


def test_concurrent_newer_report_wins(monkeypatch):
    container = FakeContainer()

    original = make_report()
    incoming = make_report()
    competing = make_report()

    incoming["scanned_at"] = "2026-11-28T06:00:00+00:00"
    competing["scanned_at"] = "2026-11-28T07:00:00+00:00"

    save_coverage_report(container, original)

    original_upload = container.upload_blob
    triggered = False

    def competing_upload(name, data, **kwargs):
        nonlocal triggered

        if (
            name == LATEST_PATH
            and kwargs.get("etag") is not None
            and not triggered
        ):
            triggered = True

            save_coverage_report(container, competing)

        return original_upload(name, data, **kwargs)

    monkeypatch.setattr(
        container, "upload_blob", competing_upload
    )

    result = save_coverage_report(container, incoming)

    assert triggered is True
    assert result["latest_updated"] is False
    assert json.loads(container.blobs[LATEST_PATH]) == competing
    assert len(container.blobs) == 4


def test_concurrent_older_report_is_replaced(monkeypatch):
    container = FakeContainer()

    original = make_report()
    incoming = make_report()
    competing = make_report()

    incoming["scanned_at"] = "2026-11-28T07:00:00+00:00"
    competing["scanned_at"] = "2026-11-28T06:00:00+00:00"

    save_coverage_report(container, original)

    original_upload = container.upload_blob
    triggered = False

    def competing_upload(name, data, **kwargs):
        nonlocal triggered

        if (
            name == LATEST_PATH
            and kwargs.get("etag") is not None
            and not triggered
        ):
            triggered = True

            save_coverage_report(container, competing)

        return original_upload(name, data, **kwargs)

    monkeypatch.setattr(
        container, "upload_blob", competing_upload
    )

    result = save_coverage_report(container, incoming)

    assert triggered is True
    assert result["latest_updated"] is True
    assert json.loads(container.blobs[LATEST_PATH]) == incoming
    assert len(container.blobs) == 4


def test_concurrent_latest_creation(monkeypatch):
    container = FakeContainer()

    incoming = make_report()
    competing = make_report()

    competing["scanned_at"] = "2026-11-28T06:00:00+00:00"

    original_upload = container.upload_blob
    triggered = False

    def competing_upload(name, data, **kwargs):
        nonlocal triggered

        if name == LATEST_PATH and not triggered:
            triggered = True

            save_coverage_report(container, competing)

        return original_upload(name, data, **kwargs)

    monkeypatch.setattr(
        container, "upload_blob", competing_upload
    )

    result = save_coverage_report(container, incoming)

    assert triggered is True
    assert result["latest_updated"] is False
    assert json.loads(container.blobs[LATEST_PATH]) == competing
    assert len(container.blobs) == 3


def test_retry_exhaustion_preserves_history(monkeypatch):
    container = FakeContainer()

    original = make_report()
    incoming = make_report()

    incoming["scanned_at"] = "2026-11-28T06:00:00+00:00"

    save_coverage_report(container, original)

    original_upload = container.upload_blob
    attempts = 0

    def failing_upload(name, data, **kwargs):
        nonlocal attempts

        if name == LATEST_PATH:
            attempts += 1
            raise ResourceModifiedError("Simulated conflict")

        return original_upload(name, data, **kwargs)

    monkeypatch.setattr(
        container, "upload_blob", failing_upload
    )

    with pytest.raises(RuntimeError, match="retry limit"):
        save_coverage_report(container, incoming)

    assert attempts == 5
    assert json.loads(container.blobs[LATEST_PATH]) == original

    historical_reports = [
        json.loads(payload)
        for name, payload in container.blobs.items()
        if name.startswith(f"{COVERAGE_ROOT}/reports/")
    ]

    assert incoming in historical_reports
    assert original in historical_reports


def test_corrupt_latest_preserves_history():
    container = FakeContainer({
        LATEST_PATH: b"invalid JSON"
    })

    incoming = make_report()

    with pytest.raises(ValueError):
        save_coverage_report(container, incoming)

    assert container.blobs[LATEST_PATH] == b"invalid JSON"

    historical_reports = [
        json.loads(payload)
        for name, payload in container.blobs.items()
        if name.startswith(f"{COVERAGE_ROOT}/reports/")
    ]

    assert incoming in historical_reports