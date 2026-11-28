import pytest

from azure.core import MatchConditions
from azure.core.exceptions import (
    ResourceExistsError,
    ResourceModifiedError,
)

from tests.fake_storage import FakeContainer


def test_etag_changes_after_write():
    container = FakeContainer()
    blob = container.get_blob_client("test.json")

    blob.upload_blob(b"first")
    first_etag = blob.get_blob_properties().etag

    blob.upload_blob(b"second", overwrite=True)
    second_etag = blob.get_blob_properties().etag

    assert first_etag != second_etag


def test_conditional_write_with_matching_etag():
    container = FakeContainer()
    blob = container.get_blob_client("test.json")

    blob.upload_blob(b"first")
    etag = blob.get_blob_properties().etag

    blob.upload_blob(
        b"second",
        overwrite=True,
        etag=etag,
        match_condition=MatchConditions.IfNotModified,
    )

    assert blob.download_blob().readall() == b"second"


def test_conditional_write_rejects_stale_etag():
    container = FakeContainer()
    blob = container.get_blob_client("test.json")

    blob.upload_blob(b"original")

    # Worker A reads the original version.
    stale_etag = blob.get_blob_properties().etag

    # Worker B updates the blob.
    blob.upload_blob(b"newer", overwrite=True)

    # Worker A attempts to overwrite Worker B.
    with pytest.raises(ResourceModifiedError):
        blob.upload_blob(
            b"outdated",
            overwrite=True,
            etag=stale_etag,
            match_condition=MatchConditions.IfNotModified,
        )

    assert blob.download_blob().readall() == b"newer"


def test_create_only_rejects_existing_blob():
    container = FakeContainer()
    blob = container.get_blob_client("test.json")

    blob.upload_blob(b"original", overwrite=False)

    with pytest.raises(ResourceExistsError):
        blob.upload_blob(b"replacement", overwrite=False)

    assert blob.download_blob().readall() == b"original"


def test_download_preserves_original_etag():
    container = FakeContainer()
    blob = container.get_blob_client("test.json")

    blob.upload_blob(b"original")

    download = blob.download_blob()
    original_etag = download.properties.etag

    blob.upload_blob(b"newer", overwrite=True)

    assert download.readall() == b"original"
    assert download.properties.etag == original_etag
    assert blob.get_blob_properties().etag != original_etag