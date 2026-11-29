
"""Read-only coverage reconciliation for GGG currency exchange data."""

from datetime import datetime, timedelta, timezone

import hashlib
import json

from uuid import uuid4

from azure.core import MatchConditions
from azure.core.exceptions import (
    ResourceExistsError,
    ResourceModifiedError,
    ResourceNotFoundError,
)

RAW_ROOT = "ggg/poe2/hourly"
EMPTY_ROOT = "ggg/poe2/empty"
STAGING_ROOT = "analytics/ggg/poe2/staging_v1"
DAILY_ROOT = "analytics/ggg/poe2/daily_v1"
MANIFEST_ROOT = "analytics/ggg/poe2/manifests/daily_v1"
COVERAGE_ROOT = "analytics/ggg/poe2/coverage/v1"

HOUR = 3600
MAX_BOUNDED_SCAN_DAYS = 7

# Earliest confirmed historical snapshot.
HISTORY_START = 1734048000


def list_names(container, prefix):
    """Return the blob names under a storage prefix."""
    return {
        blob.name
        for blob in container.list_blobs(
            name_starts_with=f"{prefix}/"
        )
    }


def extract_ids(names, suffix, prefix=None):
    """Extract valid hour-aligned snapshot IDs."""
    ids = set()

    for name in names:
        filename = name.rsplit("/", 1)[-1]

        if not filename.endswith(suffix):
            continue

        value = filename[:-len(suffix)]

        if not value.isascii() or not value.isdecimal():
            continue

        change_id = int(value)

        if change_id <= 0 or change_id % HOUR != 0:
            continue

        if prefix is not None:
            expected_path = f"{prefix}/{change_id}{suffix}"

            if name != expected_path:
                continue

        ids.add(change_id)

    return ids

def timestamp_prefixes(start_id, end_id):
    """Return decimal prefixes covering an exclusive ID range."""

    if (
        type(start_id) is not int
        or type(end_id) is not int
        or start_id <= 0
        or end_id <= start_id
    ):
        raise ValueError("Invalid timestamp range")

    prefixes = []
    current = start_id

    while current < end_id:
        block_size = 1

        while (
            current % (block_size * 10) == 0
            and current + block_size * 10 <= end_id
        ):
            block_size *= 10

        prefixes.append(str(current // block_size))
        current += block_size

    return prefixes

def resolve_coverage_range(
    now,
    start_date=None,
    end_date=None,
):
    """Resolve and validate an exclusive UTC date range."""

    history_start = datetime.fromtimestamp(
        HISTORY_START,
        tz=timezone.utc,
    )

    completed_day_boundary = now.astimezone(
        timezone.utc
    ).replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0,
    )

    def parse_date(value, field_name):
        if not isinstance(value, str):
            raise ValueError(
                f"{field_name} must be a YYYY-MM-DD string"
            )

        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(
                f"{field_name} must be YYYY-MM-DD"
            ) from exc

        if parsed.date().isoformat() != value:
            raise ValueError(
                f"{field_name} must be YYYY-MM-DD"
            )

        return parsed.replace(tzinfo=timezone.utc)

    start = (
        history_start
        if start_date is None
        else parse_date(start_date, "start_date")
    )

    end = (
        completed_day_boundary
        if end_date is None
        else parse_date(end_date, "end_date")
    )

    if start < history_start:
        raise ValueError(
            "start_date precedes available history"
        )

    if end > completed_day_boundary:
        raise ValueError(
            "end_date includes incomplete UTC days"
        )

    if start >= end:
        raise ValueError(
            "start_date must precede end_date"
        )

    return start, end

def list_bounded_snapshot_names(
    container,
    root,
    start,
    end,
    suffix,
):
    """List canonical hourly snapshots within a UTC range."""

    start_id = int(start.timestamp())
    end_id = int(end.timestamp())

    block_size = 100000

    first_block = start_id // block_size
    last_block = (end_id - 1) // block_size

    names = set()

    for block in range(first_block, last_block + 1):
        prefix = f"{root}/{block}"

        for blob in container.list_blobs(
            name_starts_with=prefix
        ):
            names.add(blob.name)

    ids = extract_ids(
        names,
        suffix,
        prefix=root,
    )

    return {
        f"{root}/{change_id}{suffix}"
        for change_id in ids
        if start_id <= change_id < end_id
    }


def list_bounded_partition_names(
    container,
    root,
    start,
    end,
    hourly=False,
):
    """List date-partitioned blobs within a UTC range."""

    names = set()
    day = start

    while day < end:
        partition = (
            f"{root}/year={day:%Y}/"
            f"month={day:%m}"
        )

        if hourly:
            prefix = f"{partition}/day={day:%d}/"
        else:
            prefix = f"{partition}/{day:%Y-%m-%d}."

        for blob in container.list_blobs(
            name_starts_with=prefix
        ):
            names.add(blob.name)

        day += timedelta(days=1)

    return names


def list_coverage_inventory(
    container,
    start,
    end,
    full_scan=False,
):
    """Choose full or bounded storage inventory queries."""

    scan_days = (end - start).days

    if full_scan or scan_days > MAX_BOUNDED_SCAN_DAYS:
        return (
            list_names(container, RAW_ROOT),
            list_names(container, EMPTY_ROOT),
            list_names(container, STAGING_ROOT),
            list_names(container, DAILY_ROOT),
            list_names(container, MANIFEST_ROOT),
        )

    return (
        list_bounded_snapshot_names(
            container,
            RAW_ROOT,
            start,
            end,
            ".json",
        ),
        list_bounded_snapshot_names(
            container,
            EMPTY_ROOT,
            start,
            end,
            ".json",
        ),
        list_bounded_partition_names(
            container,
            STAGING_ROOT,
            start,
            end,
            hourly=True,
        ),
        list_bounded_partition_names(
            container,
            DAILY_ROOT,
            start,
            end,
        ),
        list_bounded_partition_names(
            container,
            MANIFEST_ROOT,
            start,
            end,
        ),
    )

def scan_coverage(
    container,
    start_date=None,
    end_date=None,
):
    """Inspect storage coverage without modifying any blobs."""

    now = datetime.now(timezone.utc)

    day, end = resolve_coverage_range(
        now,
        start_date=start_date,
        end_date=end_date,
    )

    full_scan = (
        start_date is None
        and end_date is None
    )

    (
        raw_names,
        empty_names,
        staging_names,
        daily_names,
        manifest_names,
    ) = list_coverage_inventory(
        container,
        day,
        end,
        full_scan=full_scan,
    )

    raw_ids = extract_ids(
        raw_names, ".json", prefix=RAW_ROOT
    )

    empty_ids = extract_ids(
        empty_names, ".json", prefix=EMPTY_ROOT
    )

    report = {
        "coverage_version": 2,
        "scanned_at": now.isoformat(),
        "start_date": day.date().isoformat(),
        "end_date_exclusive": end.date().isoformat(),
        "read_only": True,
        "summary": {
            "days_scanned": 0,
            "expected_hours": 0,
            "raw_hours": 0,
            "documented_empty_hours": 0,
            "invalid_empty_hours": 0,
            "unexplained_missing_hours": 0,
            "conflicting_hours": 0,
            "missing_staging_hours": 0,
            "unexpected_missing_staging_hours": 0,
            "missing_daily_files": 0,
            "missing_manifests": 0,
            "orphaned_daily_files": 0,
            "orphaned_manifests": 0,
            "invalid_manifests": 0,
            "unverified_cleanup_claims": 0,
            "days_requiring_manual_review": 0,
            "days_ready_for_compaction": 0,
            "days_ready_with_empty_hours": 0,
        },
        "issues": [],
    }

    summary = report["summary"]

    while day < end:
        day_string = day.date().isoformat()
        start_id = int(day.timestamp())

        expected = set(
            range(start_id, start_id + 86400, HOUR)
        )

        raw = expected & raw_ids
        empty = expected & empty_ids
        conflicts = raw & empty
        documented_empty = set()
        validated_markers = []
        invalid_markers = []

        for change_id in sorted(empty - raw):
            try:
                marker = validate_empty_marker(
                    container, change_id
                )
                validated_markers.append(marker)
                documented_empty.add(change_id)

            except (ValueError, TypeError) as exc:
                invalid_markers.append({
                    "change_id": change_id,
                    "error": str(exc),
                })

        unexplained = expected - raw - empty

        staging_prefix = (
            f"{STAGING_ROOT}/year={day:%Y}/"
            f"month={day:%m}/day={day:%d}"
        )

        daily_path = (
            f"{DAILY_ROOT}/year={day:%Y}/"
            f"month={day:%m}/{day_string}.parquet"
        )

        manifest_path = (
            f"{MANIFEST_ROOT}/year={day:%Y}/"
            f"month={day:%m}/{day_string}.json"
        )

        has_daily = daily_path in daily_names
        has_manifest = manifest_path in manifest_names

        # Classify daily storage state.
        if has_daily and has_manifest:
            storage_state = "both_present"

        elif has_daily:
            storage_state = "orphaned_daily"

        elif has_manifest:
            storage_state = "orphaned_manifest"

        else:
            storage_state = "uncompacted"

        manual_review_required = storage_state in (
            "orphaned_daily",
            "orphaned_manifest",
        )

        missing_staging = {
            change_id
            for change_id in raw
            if (
                f"{staging_prefix}/{change_id}.parquet"
                not in staging_names
            )
        }

        coverage_complete = (
            not unexplained
            and not conflicts
            and not invalid_markers
        )

        # Validate compacted-day manifest metadata.
        cleanup_state = "not_applicable"
        manifest_validation = None
        manifest_error = None
        unexpected_missing_staging = set()

        if storage_state == "both_present":
            try:
                manifest_validation = validate_daily_manifest(
                    container,
                    day_string,
                    daily_path,
                    manifest_path,
                )

                cleanup_state = manifest_validation[
                    "cleanup_state"
                ]

            except (ValueError, TypeError) as exc:
                cleanup_state = "invalid_manifest"
                manifest_error = str(exc)

            # V2 manifests require all 24 hourly sources.
            unexpected_missing_staging = {
                change_id
                for change_id in expected
                if (
                    f"{staging_prefix}/{change_id}.parquet"
                    not in staging_names
                )
            }

            # No cleanup operation is currently authorized.
            # Missing staging behind compacted artifacts
            # must therefore be reviewed manually.
            if (
                unexpected_missing_staging
                or cleanup_state != "disabled"
                or not coverage_complete
                or documented_empty
            ):
                manual_review_required = True

        # Only uncompacted days are eligible for
        # staging regeneration at this stage.
        recovery_required = (
            missing_staging
            if storage_state == "uncompacted"
            else set()
        )

        ready = (
            coverage_complete
            and not missing_staging
            and storage_state == "uncompacted"
        )

        summary["days_scanned"] += 1
        summary["expected_hours"] += 24
        summary["raw_hours"] += len(raw)
        summary["documented_empty_hours"] += len(
            documented_empty
        )
        summary["unexplained_missing_hours"] += len(
            unexplained
        )
        summary["conflicting_hours"] += len(conflicts)
        summary["invalid_empty_hours"] += len(
            invalid_markers
        )
        summary["missing_staging_hours"] += len(
            recovery_required
        )
        summary["unexpected_missing_staging_hours"] += len(
            unexpected_missing_staging
        )

        summary["missing_daily_files"] += int(not has_daily)
        summary["missing_manifests"] += int(not has_manifest)

        summary["orphaned_daily_files"] += int(
            storage_state == "orphaned_daily"
        )
        summary["orphaned_manifests"] += int(
            storage_state == "orphaned_manifest"
        )
        summary["invalid_manifests"] += int(
            cleanup_state == "invalid_manifest"
        )
        summary["unverified_cleanup_claims"] += int(
            cleanup_state == "unverified_claim"
        )
        summary["days_requiring_manual_review"] += int(
            manual_review_required
        )

        if ready:
            if documented_empty:
                summary["days_ready_with_empty_hours"] += 1
            else:
                summary["days_ready_for_compaction"] += 1

        if (
            documented_empty
            or invalid_markers
            or unexplained
            or conflicts
            or missing_staging
            or unexpected_missing_staging
            or manual_review_required
            or not has_daily
            or not has_manifest
        ):
            report["issues"].append({
                "date": day_string,
                "expected_hours": 24,
                "validated_empty_markers": validated_markers,
                "invalid_empty_markers": invalid_markers,
                "raw_hours": len(raw),
                "documented_empty_ids": sorted(
                    documented_empty
                ),
                "unexplained_missing_ids": sorted(
                    unexplained
                ),
                "conflicting_ids": sorted(conflicts),
                "missing_staging_ids": sorted(
                    missing_staging
                ),
                "unexpected_missing_staging_ids": sorted(
                    unexpected_missing_staging
                ),
                "recovery_required_ids": sorted(
                    recovery_required
                ),
                "daily_exists": has_daily,
                "manifest_exists": has_manifest,
                "storage_state": storage_state,
                "cleanup_state": cleanup_state,
                "manifest_validation": manifest_validation,
                "manifest_error": manifest_error,
                "manual_review_required": manual_review_required,
                "coverage_complete": coverage_complete,
                "ready_for_compaction": ready,
                "requires_empty_hour_support": bool(
                    documented_empty
                ),
            })

        day += timedelta(days=1)

    return report

def validate_daily_manifest(
    container,
    day_string,
    daily_path,
    manifest_path,
):
    """Validate daily manifest metadata without modifying storage."""

    payload = container.download_blob(
        manifest_path
    ).readall()

    record = json.loads(payload)

    if not isinstance(record, dict):
        raise ValueError("Invalid manifest object")

    if (
        type(record.get("verification_version")) is not int
        or record["verification_version"] != 2
    ):
        raise ValueError("Unsupported verification version")

    if record.get("status") != "verified":
        raise ValueError("Manifest is not verified")

    if record.get("date") != day_string:
        raise ValueError("Manifest date mismatch")

    if record.get("output") != daily_path:
        raise ValueError("Manifest output path mismatch")

    if (
        type(record.get("hours")) is not int
        or record["hours"] != 24
    ):
        raise ValueError("Manifest must cover 24 hours")

    rows = record.get("rows")

    if type(rows) is not int or rows <= 0:
        raise ValueError("Invalid manifest row count")

    input_hash = record.get("input_sha256")
    output_hash = record.get("output_sha256")

    for fingerprint in (input_hash, output_hash):
        if (
            not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or any(
                char not in "0123456789abcdef"
                for char in fingerprint
            )
        ):
            raise ValueError("Invalid manifest fingerprint")

    if input_hash != output_hash:
        raise ValueError("Manifest fingerprints differ")

    verified_at = record.get("verified_at")

    if not isinstance(verified_at, str):
        raise ValueError("Missing verification timestamp")

    verified = datetime.fromisoformat(
        verified_at.replace("Z", "+00:00")
    )

    if verified.utcoffset() is None:
        raise ValueError("Verification timestamp lacks timezone")

    day = datetime.fromisoformat(
        day_string
    ).replace(tzinfo=timezone.utc)

    if verified < day + timedelta(days=1):
        raise ValueError("Manifest verified before day closed")

    if verified > datetime.now(timezone.utc):
        raise ValueError("Future verification timestamp")

    sources = record.get("sources")

    if not isinstance(sources, list) or len(sources) != 24:
        raise ValueError("Invalid manifest source list")

    staging_prefix = (
        f"{STAGING_ROOT}/year={day:%Y}/"
        f"month={day:%m}/day={day:%d}"
    )

    start_id = int(day.timestamp())
    source_rows = 0

    for hour, source in enumerate(sources):
        if not isinstance(source, dict):
            raise ValueError("Invalid manifest source")

        expected_id = start_id + hour * HOUR

        expected_path = (
            f"{staging_prefix}/{expected_id}.parquet"
        )

        if source.get("blob") != expected_path:
            raise ValueError("Manifest source path mismatch")

        if (
            type(source.get("change_id")) is not int
            or source["change_id"] != expected_id
        ):
            raise ValueError("Manifest source change ID mismatch")

        count = source.get("rows")

        if type(count) is not int or count <= 0:
            raise ValueError("Invalid source row count")

        source_rows += count

    if source_rows != rows:
        raise ValueError("Manifest source row totals differ")

    cleanup_status = record.get("cleanup_status")

    if cleanup_status == "disabled":
        cleanup_state = "disabled"
    else:
        cleanup_state = "unverified_claim"

    return {
        "verification_version": 2,
        "rows": rows,
        "sha256": output_hash,
        "manifest_sha256": hashlib.sha256(
            payload
        ).hexdigest(),
        "cleanup_state": cleanup_state,
    }

def validate_empty_marker(container, change_id):
    """Validate and fingerprint a recorded empty GGG response."""

    if (
        type(change_id) is not int
        or change_id <= 0
        or change_id % HOUR != 0
    ):
        raise ValueError("Invalid expected change_id")

    path = f"{EMPTY_ROOT}/{change_id}.json"

    payload = container.download_blob(path).readall()
    marker = json.loads(payload)

    if not isinstance(marker, dict):
        raise ValueError(f"Invalid marker object: {path}")

    if (
        type(marker.get("change_id")) is not int
        or marker["change_id"] != change_id
    ):
        raise ValueError(f"Marker change_id mismatch: {path}")

    if marker.get("status") != "empty_markets":
        raise ValueError(f"Invalid marker status: {path}")

    next_id = marker.get("next_change_id")

    if (
        type(next_id) is not int
        or next_id <= change_id
        or next_id % HOUR != 0
    ):
        raise ValueError(f"Invalid next_change_id: {path}")

    checked_at = marker.get("checked_at")

    if not isinstance(checked_at, str):
        raise ValueError(f"Missing checked_at: {path}")

    checked = datetime.fromisoformat(
        checked_at.replace("Z", "+00:00")
    )

    if checked.utcoffset() is None:
        raise ValueError(f"Missing timestamp timezone: {path}")

    if checked.timestamp() < change_id + HOUR:
        raise ValueError(f"Marker checked before hour closed: {path}")

    if checked > datetime.now(timezone.utc):
        raise ValueError(f"Future checked_at timestamp: {path}")

    raw_path = f"{RAW_ROOT}/{change_id}.json"

    if container.get_blob_client(raw_path).exists():
        raise ValueError(f"Conflicting raw snapshot: {path}")

    return {
        "change_id": change_id,
        "next_change_id": next_id,
        "checked_at": checked_at,
        "status": "empty_markets",
        "blob": path,
        "sha256": hashlib.sha256(payload).hexdigest(),
    }

def update_latest_report(
    container,
    latest_path,
    payload,
    scanned_at,
    max_attempts=5,
):
    """Update latest only if the incoming report is newer."""

    blob = container.get_blob_client(latest_path)

    for attempt in range(max_attempts):
        try:
            download = blob.download_blob()
            current_payload = download.readall()
            current_etag = download.properties.etag

        except (ResourceNotFoundError, FileNotFoundError):
            # No latest report exists yet.
            try:
                blob.upload_blob(
                    payload,
                    overwrite=False,
                )
                return True

            except ResourceExistsError:
                # Another worker created it first.
                continue

        current_report = json.loads(current_payload)

        current_timestamp = datetime.fromisoformat(
            current_report["scanned_at"]
        )

        if current_timestamp.utcoffset() is None:
            raise ValueError(
                "Latest report timestamp lacks timezone"
            )

        if current_timestamp >= scanned_at:
            return False

        try:
            blob.upload_blob(
                payload,
                overwrite=True,
                etag=current_etag,
                match_condition=MatchConditions.IfNotModified,
            )

            return True

        except (ResourceModifiedError, ResourceNotFoundError):
            # Another worker changed or removed the blob.
            # Read the latest version before retrying.
            continue

    raise RuntimeError(
        "Latest coverage report update exceeded retry limit"
    )

def save_coverage_report(container, report):
    """Persist a coverage report and update the latest report."""

    if report.get("coverage_version") != 2:
        raise ValueError("Unsupported coverage report version")

    if report.get("read_only") is not True:
        raise ValueError("Expected a read-only scan report")

    scanned_at = datetime.fromisoformat(
        report["scanned_at"]
    )

    if scanned_at.utcoffset() is None:
        raise ValueError("Report timestamp lacks timezone")

    scanned_at = scanned_at.astimezone(timezone.utc)

    report_id = (
        scanned_at.strftime("%Y%m%dT%H%M%S%fZ")
        + "-"
        + uuid4().hex
    )

    history_path = (
        f"{COVERAGE_ROOT}/reports/"
        f"year={scanned_at:%Y}/"
        f"month={scanned_at:%m}/"
        f"day={scanned_at:%d}/"
        f"{report_id}.json"
    )

    latest_path = f"{COVERAGE_ROOT}/latest.json"

    payload = json.dumps(
        report,
        indent=2,
        allow_nan=False,
    ).encode("utf-8")

    # Save the immutable historical report.
    container.upload_blob(
        history_path,
        payload,
        overwrite=False,
    )

    # Independently verify the saved bytes.
    saved = container.download_blob(
        history_path
    ).readall()

    if saved != payload:
        raise RuntimeError(
            "Historical coverage report verification failed"
        )

    # Update latest using concurrency protection.
    latest_updated = update_latest_report(
        container,
        latest_path,
        payload,
        scanned_at,
    )

    return {
        "status": "saved",
        "history_blob": history_path,
        "latest_blob": latest_path,
        "latest_updated": latest_updated,
        "size_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }