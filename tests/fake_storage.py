from types import SimpleNamespace

from azure.core import MatchConditions
from azure.core.exceptions import (
    ResourceExistsError,
    ResourceModifiedError,
)


class FakeDownload:
    def __init__(self, data, etag):
        self.data = data
        self.properties = SimpleNamespace(etag=etag)

    def readall(self):
        return self.data


class FakeBlob:
    def __init__(self, container, name):
        self.container = container
        self.name = name

    def exists(self):
        return self.name in self.container.blobs

    def get_blob_properties(self):
        if not self.exists():
            raise FileNotFoundError(self.name)

        return SimpleNamespace(
            etag=self.container.etags[self.name],
            size=len(self.container.blobs[self.name]),
        )

    def download_blob(self):
        return self.container.download_blob(self.name)

    def upload_blob(
        self,
        data,
        overwrite=False,
        etag=None,
        match_condition=None,
    ):
        return self.container.upload_blob(
            self.name,
            data,
            overwrite=overwrite,
            etag=etag,
            match_condition=match_condition,
        )


class FakeContainer:
    def __init__(self, blobs=None):
        self.blobs = dict(blobs or {})
        self.etags = {}
        self.version = 0

        for name in self.blobs:
            self.etags[name] = self.next_etag()

    def next_etag(self):
        self.version += 1
        return f'"{self.version}"'

    def list_blobs(self, name_starts_with=""):
        return [
            SimpleNamespace(
                name=name,
                size=len(data),
                etag=self.etags[name],
            )
            for name, data in sorted(self.blobs.items())
            if name.startswith(name_starts_with)
        ]

    def get_blob_client(self, name):
        return FakeBlob(self, name)

    def download_blob(self, name):
        if name not in self.blobs:
            raise FileNotFoundError(name)

        return FakeDownload(
            self.blobs[name],
            self.etags[name],
        )

    def upload_blob(
        self,
        name,
        data,
        overwrite=False,
        etag=None,
        match_condition=None,
    ):
        if match_condition == MatchConditions.IfNotModified:
            if (
                name not in self.blobs
                or self.etags.get(name) != etag
            ):
                raise ResourceModifiedError(
                    "ETag mismatch"
                )

        if name in self.blobs and not overwrite:
            raise ResourceExistsError(name)

        self.blobs[name] = bytes(data)
        self.etags[name] = self.next_etag()

        return {"etag": self.etags[name]}