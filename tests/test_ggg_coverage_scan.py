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

def test_explicit_coverage_date_range():
    container = complete_container()

    report = coverage.scan_coverage(
        container,
        start_date="2024-12-13",
        end_date="2024-12-14",
    )

    assert report["start_date"] == "2024-12-13"
    assert report["end_date_exclusive"] == "2024-12-14"
    assert report["summary"]["days_scanned"] == 1
    assert report["summary"]["expected_hours"] == 24
    assert report["summary"]["raw_hours"] == 24


def test_start_date_only():
    container = complete_container()

    report = coverage.scan_coverage(
        container,
        start_date="2024-12-13",
    )

    assert report["start_date"] == "2024-12-13"
    assert report["end_date_exclusive"] == "2024-12-14"
    assert report["summary"]["days_scanned"] == 1


def test_end_date_only():
    container = complete_container()

    report = coverage.scan_coverage(
        container,
        end_date="2024-12-14",
    )

    assert report["start_date"] == "2024-12-13"
    assert report["end_date_exclusive"] == "2024-12-14"
    assert report["summary"]["days_scanned"] == 1


def test_explicit_range_matches_full_scan():
    container = complete_container()

    full = coverage.scan_coverage(container)

    bounded = coverage.scan_coverage(
        container,
        start_date="2024-12-13",
        end_date="2024-12-14",
    )

    assert bounded["summary"] == full["summary"]
    assert bounded["issues"] == full["issues"]


@pytest.mark.parametrize(
    "start_date,end_date",
    [
        ("invalid", "2024-12-14"),
        ("2024-12-13", "invalid"),
        ("20241213", "2024-12-14"),
        ("2024-12-13", "20241214"),
        ("2024-12-14", "2024-12-13"),
        ("2024-12-13", "2024-12-13"),
        ("2024-12-12", "2024-12-14"),
        ("2024-12-13", "2024-12-15"),
        ("2024-12-14", None),
        (20241213, "2024-12-14"),
        ("2024-12-13", 20241214),
    ],
)
def test_invalid_coverage_date_range(
    start_date,
    end_date,
):
    container = complete_container()

    with pytest.raises(ValueError):
        coverage.scan_coverage(
            container,
            start_date=start_date,
            end_date=end_date,
        )

def test_bounded_snapshot_inventory():
    container = complete_container()

    before = HOURS[0] - 3600
    after = HOURS[-1] + 3600

    for change_id in (before, after):
        container.upload_blob(
            f"{coverage.RAW_ROOT}/{change_id}.json",
            b"{}",
        )

    start = coverage.datetime.fromisoformat(
        "2024-12-13T00:00:00+00:00"
    )

    end = start + coverage.timedelta(days=1)

    names = coverage.list_bounded_snapshot_names(
        container,
        coverage.RAW_ROOT,
        start,
        end,
        ".json",
    )

    assert names == {
        f"{coverage.RAW_ROOT}/{change_id}.json"
        for change_id in HOURS
    }


def test_bounded_snapshot_prefix_boundary():
    container = complete_container()

    start = coverage.datetime.fromisoformat(
        "2024-12-13T00:00:00+00:00"
    )

    end = start + coverage.timedelta(days=3)

    expected_ids = range(
        int(start.timestamp()),
        int(end.timestamp()),
        3600,
    )

    for change_id in expected_ids:
        container.upload_blob(
            f"{coverage.RAW_ROOT}/{change_id}.json",
            b"{}",
            overwrite=True,
        )

    names = coverage.list_bounded_snapshot_names(
        container,
        coverage.RAW_ROOT,
        start,
        end,
        ".json",
    )

    assert len(names) == 72

    assert names == {
        f"{coverage.RAW_ROOT}/{change_id}.json"
        for change_id in expected_ids
    }


@pytest.mark.parametrize(
    "start_date,end_date",
    [
        ("2025-01-31", "2025-02-02"),
        ("2024-12-31", "2025-01-02"),
    ],
)
@pytest.mark.parametrize(
    "root,hourly,suffix",
    [
        (coverage.STAGING_ROOT, True, ".parquet"),
        (coverage.DAILY_ROOT, False, ".parquet"),
        (coverage.MANIFEST_ROOT, False, ".json"),
    ],
)
def test_bounded_partition_calendar_boundaries(
    start_date,
    end_date,
    root,
    hourly,
    suffix,
):
    container = complete_container()

    start = coverage.datetime.fromisoformat(
        start_date + "T00:00:00+00:00"
    )

    end = coverage.datetime.fromisoformat(
        end_date + "T00:00:00+00:00"
    )

    expected = set()

    day = start - coverage.timedelta(days=1)

    while day <= end:
        partition = (
            f"{root}/year={day:%Y}/"
            f"month={day:%m}"
        )

        if hourly:
            change_id = int(day.timestamp())

            name = (
                f"{partition}/day={day:%d}/"
                f"{change_id}{suffix}"
            )
        else:
            name = (
                f"{partition}/"
                f"{day:%Y-%m-%d}{suffix}"
            )

        container.upload_blob(name, b"test")

        if start <= day < end:
            expected.add(name)

        day += coverage.timedelta(days=1)

    names = coverage.list_bounded_partition_names(
        container,
        root,
        start,
        end,
        hourly=hourly,
    )

    assert names == expected


def test_invalid_range_makes_no_storage_requests(
    monkeypatch,
):
    container = complete_container()

    def unexpected_listing(*args, **kwargs):
        pytest.fail(
            "Invalid range attempted storage access"
        )

    monkeypatch.setattr(
        container,
        "list_blobs",
        unexpected_listing,
    )

    with pytest.raises(ValueError):
        coverage.scan_coverage(
            container,
            start_date="invalid",
        )

def test_bounded_inventory_reduces_returned_blobs(
    monkeypatch,
):
    container = complete_container()

    start = coverage.datetime.fromisoformat(
        "2024-12-13T00:00:00+00:00"
    )

    end = start + coverage.timedelta(days=1)

    # Simulate 90 days of historical raw snapshots.
    history_start = start - coverage.timedelta(days=90)

    for change_id in range(
        int(history_start.timestamp()),
        int(start.timestamp()),
        3600,
    ):
        container.upload_blob(
            f"{coverage.RAW_ROOT}/{change_id}.json",
            b"{}",
            overwrite=True,
        )

    original_listing = container.list_blobs
    calls = []

    def tracked_listing(name_starts_with=""):
        blobs = list(
            original_listing(
                name_starts_with=name_starts_with
            )
        )

        calls.append({
            "prefix": name_starts_with,
            "returned": len(blobs),
        })

        return blobs

    monkeypatch.setattr(
        container,
        "list_blobs",
        tracked_listing,
    )

    full = coverage.list_names(
        container,
        coverage.RAW_ROOT,
    )

    full_returned = sum(
        call["returned"] for call in calls
    )

    assert len(full) == 2184

    calls.clear()

    bounded = coverage.list_bounded_snapshot_names(
        container,
        coverage.RAW_ROOT,
        start,
        end,
        ".json",
    )

    bounded_returned = sum(
        call["returned"] for call in calls
    )

    assert len(bounded) == 24
    assert bounded_returned < full_returned
    assert len(calls) <= 2

    assert all(
        call["prefix"] != f"{coverage.RAW_ROOT}/"
        for call in calls
    )


def test_bounded_scanner_avoids_root_listings(
    monkeypatch,
):
    container = complete_container()

    original_listing = container.list_blobs
    prefixes = []

    def tracked_listing(name_starts_with=""):
        prefixes.append(name_starts_with)

        return original_listing(
            name_starts_with=name_starts_with
        )

    monkeypatch.setattr(
        container,
        "list_blobs",
        tracked_listing,
    )

    report = coverage.scan_coverage(
        container,
        start_date="2024-12-13",
        end_date="2024-12-14",
    )

    assert report["summary"]["days_scanned"] == 1

    roots = {
        f"{coverage.RAW_ROOT}/",
        f"{coverage.EMPTY_ROOT}/",
        f"{coverage.STAGING_ROOT}/",
        f"{coverage.DAILY_ROOT}/",
        f"{coverage.MANIFEST_ROOT}/",
    }

    assert prefixes
    assert not roots.intersection(prefixes)
    assert len(prefixes) <= 7


def test_full_scanner_preserves_root_listings(
    monkeypatch,
):
    container = complete_container()

    original_listing = container.list_blobs
    prefixes = []

    def tracked_listing(name_starts_with=""):
        prefixes.append(name_starts_with)

        return original_listing(
            name_starts_with=name_starts_with
        )

    monkeypatch.setattr(
        container,
        "list_blobs",
        tracked_listing,
    )

    coverage.scan_coverage(container)

    assert set(prefixes) == {
        f"{coverage.RAW_ROOT}/",
        f"{coverage.EMPTY_ROOT}/",
        f"{coverage.STAGING_ROOT}/",
        f"{coverage.DAILY_ROOT}/",
        f"{coverage.MANIFEST_ROOT}/",
    }

    assert len(prefixes) == 5


def test_bounded_scanner_multiple_days(
    monkeypatch,
):
    container = complete_container()

    class LaterDatetime(coverage.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(
                2024, 12, 17, 12, 0,
                tzinfo=coverage.timezone.utc,
            )

    monkeypatch.setattr(
        coverage,
        "datetime",
        LaterDatetime,
    )

    full = coverage.scan_coverage(container)

    bounded = coverage.scan_coverage(
        container,
        start_date="2024-12-14",
        end_date="2024-12-16",
    )

    assert full["summary"]["days_scanned"] == 4
    assert bounded["summary"]["days_scanned"] == 2

    assert bounded["summary"]["expected_hours"] == 48
    assert bounded["summary"]["raw_hours"] == 0

    assert bounded["summary"][
        "unexplained_missing_hours"
    ] == 48

    assert [
        issue["date"]
        for issue in bounded["issues"]
    ] == [
        "2024-12-14",
        "2024-12-15",
    ]

    assert bounded["issues"] == [
        issue
        for issue in full["issues"]
        if "2024-12-14" <= issue["date"] < "2024-12-16"
    ]

@pytest.mark.parametrize(
    "days,expect_full",
    [
        (1, False),
        (3, False),
        (7, False),
        (8, True),
        (30, True),
        (365, True),
    ],
)
def test_inventory_strategy_crossover(
    monkeypatch,
    days,
    expect_full,
):
    container = complete_container()

    start = coverage.datetime.fromisoformat(
        "2024-12-13T00:00:00+00:00"
    )

    end = start + coverage.timedelta(days=days)

    original_listing = container.list_blobs
    prefixes = []

    def tracked_listing(name_starts_with=""):
        prefixes.append(name_starts_with)

        return original_listing(
            name_starts_with=name_starts_with
        )

    monkeypatch.setattr(
        container,
        "list_blobs",
        tracked_listing,
    )

    coverage.list_coverage_inventory(
        container,
        start,
        end,
    )

    roots = {
        f"{coverage.RAW_ROOT}/",
        f"{coverage.EMPTY_ROOT}/",
        f"{coverage.STAGING_ROOT}/",
        f"{coverage.DAILY_ROOT}/",
        f"{coverage.MANIFEST_ROOT}/",
    }

    if expect_full:
        assert set(prefixes) == roots
        assert len(prefixes) == 5
    else:
        assert prefixes
        assert not roots.intersection(prefixes)


def test_large_range_preserves_scan_boundaries(
    monkeypatch,
):
    container = complete_container()

    class LaterDatetime(coverage.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(
                2025, 1, 15, 12, 0,
                tzinfo=coverage.timezone.utc,
            )

    monkeypatch.setattr(
        coverage,
        "datetime",
        LaterDatetime,
    )

    report = coverage.scan_coverage(
        container,
        start_date="2024-12-14",
        end_date="2024-12-24",
    )

    assert report["start_date"] == "2024-12-14"
    assert report["end_date_exclusive"] == "2024-12-24"

    assert report["summary"]["days_scanned"] == 10
    assert report["summary"]["expected_hours"] == 240
    assert report["summary"]["raw_hours"] == 0

    assert report["summary"][
        "unexplained_missing_hours"
    ] == 240

    assert len(report["issues"]) == 10

    assert report["issues"][0]["date"] == "2024-12-14"
    assert report["issues"][-1]["date"] == "2024-12-23"