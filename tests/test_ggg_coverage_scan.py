import json
from datetime import datetime, timezone

import pytest

import ggg_coverage as coverage
from tests.fake_storage import FakeContainer


START = 1734048000
DAY = "2024-12-13"

HOURS = [
    START + hour * 3600
    for hour in range(24)
]


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2024, 12, 14, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    monkeypatch.setattr(coverage, "datetime", FixedDatetime)


def raw_path(change_id):
    return f"{coverage.RAW_ROOT}/{change_id}.json"


def staging_path(change_id):
    return (
        f"{coverage.STAGING_ROOT}/"
        f"year=2024/month=12/day=13/{change_id}.parquet"
    )


def complete_container():
    container = FakeContainer()

    for change_id in HOURS:
        container.upload_blob(raw_path(change_id), b"{}")
        container.upload_blob(staging_path(change_id), b"parquet")

    return container


def test_complete_day():
    container = complete_container()
    report = coverage.scan_coverage(container)
    summary = report["summary"]

    assert summary["days_scanned"] == 1
    assert summary["expected_hours"] == 24
    assert summary["raw_hours"] == 24
    assert summary["unexplained_missing_hours"] == 0
    assert summary["missing_staging_hours"] == 0
    assert summary["days_ready_for_compaction"] == 1


def test_missing_raw_hour():
    container = complete_container()
    del container.blobs[raw_path(HOURS[0])]

    report = coverage.scan_coverage(container)

    assert report["summary"]["raw_hours"] == 23
    assert report["summary"]["unexplained_missing_hours"] == 1
    assert report["summary"]["days_ready_for_compaction"] == 0
    assert report["issues"][0]["unexplained_missing_ids"] == [
        HOURS[0]
    ]


def test_missing_staging_hour():
    container = complete_container()
    del container.blobs[staging_path(HOURS[0])]

    report = coverage.scan_coverage(container)

    assert report["summary"]["missing_staging_hours"] == 1
    assert report["summary"]["days_ready_for_compaction"] == 0
    assert report["issues"][0]["recovery_required_ids"] == [
        HOURS[0]
    ]


def test_documented_empty_hour():
    container = complete_container()
    change_id = HOURS[0]

    del container.blobs[raw_path(change_id)]
    del container.blobs[staging_path(change_id)]

    marker = {
        "change_id": change_id,
        "next_change_id": change_id + 3600,
        "checked_at": "2024-12-13T02:00:00+00:00",
        "status": "empty_markets",
    }

    container.upload_blob(
        f"{coverage.EMPTY_ROOT}/{change_id}.json",
        json.dumps(marker).encode(),
    )

    report = coverage.scan_coverage(container)

    assert report["summary"]["raw_hours"] == 23
    assert report["summary"]["documented_empty_hours"] == 1
    assert report["summary"]["unexplained_missing_hours"] == 0
    assert report["summary"]["days_ready_with_empty_hours"] == 1
    assert report["issues"][0]["coverage_complete"] is True


def test_conflicting_hour():
    container = complete_container()

    container.upload_blob(
        f"{coverage.EMPTY_ROOT}/{HOURS[0]}.json",
        b"{}",
    )

    report = coverage.scan_coverage(container)

    assert report["summary"]["conflicting_hours"] == 1
    assert report["summary"]["days_ready_for_compaction"] == 0
    assert report["issues"][0]["coverage_complete"] is False


def test_invalid_empty_marker():
    container = complete_container()
    del container.blobs[raw_path(HOURS[0])]
    del container.blobs[staging_path(HOURS[0])]

    container.upload_blob(
        f"{coverage.EMPTY_ROOT}/{HOURS[0]}.json",
        b"{}",
    )

    report = coverage.scan_coverage(container)

    assert report["summary"]["invalid_empty_hours"] == 1
    assert report["issues"][0]["coverage_complete"] is False
    assert report["summary"]["days_ready_with_empty_hours"] == 0


def test_scan_does_not_modify_storage():
    container = complete_container()
    before = dict(container.blobs)

    coverage.scan_coverage(container)

    assert container.blobs == before


def test_ignore_noncanonical_raw_path():
    container = complete_container()
    change_id = HOURS[0]

    del container.blobs[raw_path(change_id)]

    container.upload_blob(
        f"{coverage.RAW_ROOT}/backup/{change_id}.json",
        b"{}",
    )

    report = coverage.scan_coverage(container)

    assert report["summary"]["raw_hours"] == 23
    assert report["summary"]["unexplained_missing_hours"] == 1
    assert report["summary"]["days_ready_for_compaction"] == 0


def test_ignore_noncanonical_empty_path():
    container = complete_container()
    change_id = HOURS[0]

    del container.blobs[raw_path(change_id)]
    del container.blobs[staging_path(change_id)]

    container.upload_blob(
        f"{coverage.EMPTY_ROOT}/backup/{change_id}.json",
        b"{}",
    )

    report = coverage.scan_coverage(container)

    assert report["summary"]["documented_empty_hours"] == 0
    assert report["summary"]["unexplained_missing_hours"] == 1

def daily_file_path():
    return (
        f"{coverage.DAILY_ROOT}/"
        f"year=2024/month=12/{DAY}.parquet"
    )


def daily_manifest_path():
    return (
        f"{coverage.MANIFEST_ROOT}/"
        f"year=2024/month=12/{DAY}.json"
    )


def test_orphaned_daily_file():
    container = complete_container()

    container.upload_blob(
        daily_file_path(),
        b"parquet",
    )

    report = coverage.scan_coverage(container)
    summary = report["summary"]
    issue = report["issues"][0]

    assert summary["orphaned_daily_files"] == 1
    assert summary["orphaned_manifests"] == 0
    assert summary["days_ready_for_compaction"] == 0

    assert issue["storage_state"] == "orphaned_daily"
    assert issue["manual_review_required"] is True
    assert issue["recovery_required_ids"] == []


def test_orphaned_manifest():
    container = complete_container()

    container.upload_blob(
        daily_manifest_path(),
        b"{}",
    )

    report = coverage.scan_coverage(container)
    summary = report["summary"]
    issue = report["issues"][0]

    assert summary["orphaned_daily_files"] == 0
    assert summary["orphaned_manifests"] == 1
    assert summary["days_ready_for_compaction"] == 0

    assert issue["storage_state"] == "orphaned_manifest"
    assert issue["manual_review_required"] is True
    assert issue["recovery_required_ids"] == []


def test_orphaned_daily_blocks_staging_recovery():
    container = complete_container()

    del container.blobs[staging_path(HOURS[0])]

    container.upload_blob(
        daily_file_path(),
        b"parquet",
    )

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert issue["missing_staging_ids"] == [HOURS[0]]
    assert issue["recovery_required_ids"] == []
    assert issue["manual_review_required"] is True


def test_orphaned_manifest_blocks_staging_recovery():
    container = complete_container()

    del container.blobs[staging_path(HOURS[0])]

    container.upload_blob(
        daily_manifest_path(),
        b"{}",
    )

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert issue["missing_staging_ids"] == [HOURS[0]]
    assert issue["recovery_required_ids"] == []
    assert issue["manual_review_required"] is True

def complete_compacted_container():
    container = complete_container()

    sources = [
        {
            "blob": staging_path(change_id),
            "change_id": change_id,
            "rows": 1,
        }
        for change_id in HOURS
    ]

    manifest = {
        "verification_version": 2,
        "status": "verified",
        "date": DAY,
        "output": daily_file_path(),
        "hours": 24,
        "rows": 24,
        "sources": sources,
        "verified_at": "2024-12-14T01:00:00+00:00",
        "cleanup_status": "disabled",
        "input_sha256": "a" * 64,
        "output_sha256": "a" * 64,
    }

    container.upload_blob(
        daily_file_path(),
        b"parquet",
    )

    container.upload_blob(
        daily_manifest_path(),
        json.dumps(manifest).encode("utf-8"),
    )

    return container


def test_compacted_day_with_complete_staging():
    container = complete_compacted_container()

    report = coverage.scan_coverage(container)

    assert report["summary"][
        "unexpected_missing_staging_hours"
    ] == 0

    assert report["summary"][
        "days_requiring_manual_review"
    ] == 0

    assert report["issues"] == []


def test_compacted_day_with_missing_staging():
    container = complete_compacted_container()

    del container.blobs[staging_path(HOURS[0])]

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert report["summary"][
        "unexpected_missing_staging_hours"
    ] == 1

    assert report["summary"][
        "days_requiring_manual_review"
    ] == 1

    assert issue["manual_review_required"] is True
    assert issue["cleanup_state"] == "disabled"
    assert issue["unexpected_missing_staging_ids"] == [
        HOURS[0]
    ]
    assert issue["recovery_required_ids"] == []


def test_cleanup_claim_without_verified_record():
    container = complete_compacted_container()

    manifest = json.loads(
        container.blobs[daily_manifest_path()]
    )

    manifest["cleanup_status"] = "completed"

    container.upload_blob(
        daily_manifest_path(),
        json.dumps(manifest).encode("utf-8"),
        overwrite=True,
    )

    del container.blobs[staging_path(HOURS[0])]

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert issue["manual_review_required"] is True
    assert issue["cleanup_state"] == "unverified_claim"
    assert issue["unexpected_missing_staging_ids"] == [
        HOURS[0]
    ]
    assert issue["recovery_required_ids"] == []


def test_corrupt_manifest_with_missing_staging():
    container = complete_compacted_container()

    container.upload_blob(
        daily_manifest_path(),
        b"invalid JSON",
        overwrite=True,
    )

    del container.blobs[staging_path(HOURS[0])]

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert issue["manual_review_required"] is True
    assert issue["cleanup_state"] == "invalid_manifest"
    assert issue["unexpected_missing_staging_ids"] == [
        HOURS[0]
    ]
    assert issue["recovery_required_ids"] == []


def test_uncompacted_missing_staging_remains_recoverable():
    container = complete_container()

    del container.blobs[staging_path(HOURS[0])]

    report = coverage.scan_coverage(container)
    issue = report["issues"][0]

    assert issue["manual_review_required"] is False
    assert issue["cleanup_state"] == "not_applicable"
    assert issue["unexpected_missing_staging_ids"] == []
    assert issue["recovery_required_ids"] == [
        HOURS[0]
    ]