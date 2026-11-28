from types import SimpleNamespace


class FakeDownload:
    def __init__(self, data):
        self.data = data

    def readall(self):
        return self.data


class FakeBlob:
    def __init__(self, container, name):
        self.container = container
        self.name = name

    def exists(self):
        return self.name in self.container.blobs

    def download_blob(self):
        return self.container.download_blob(self.name)

    def upload_blob(self, data, overwrite=False):
        return self.container.upload_blob(
            self.name, data, overwrite=overwrite
        )


class FakeContainer:
    def __init__(self, blobs=None):
        self.blobs = dict(blobs or {})

    def list_blobs(self, name_starts_with=""):
        return [
            SimpleNamespace(name=name, size=len(data))
            for name, data in sorted(self.blobs.items())
            if name.startswith(name_starts_with)
        ]

    def get_blob_client(self, name):
        return FakeBlob(self, name)

    def download_blob(self, name):
        if name not in self.blobs:
            raise FileNotFoundError(name)

        return FakeDownload(self.blobs[name])

    def upload_blob(self, name, data, overwrite=False):
        if name in self.blobs and not overwrite:
            raise FileExistsError(name)

        self.blobs[name] = bytes(data)
