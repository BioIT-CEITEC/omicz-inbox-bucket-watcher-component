"""Tests for S3Client copy behaviour (single vs multipart server-side copy)."""

from __future__ import annotations

import pytest

from src.s3_client import MAX_MULTIPART_PARTS, S3Client


class FakeS3:
    """Minimal stand-in for the aiobotocore S3 client."""

    def __init__(self, size: int, fail_on_part: int | None = None):
        self.size = size
        self.fail_on_part = fail_on_part
        self.calls: list[tuple[str, dict]] = []

    def _record(self, name: str, kwargs: dict) -> None:
        self.calls.append((name, kwargs))

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]

    def kwargs_for(self, name: str) -> list[dict]:
        return [kwargs for call, kwargs in self.calls if call == name]

    async def head_object(self, **kwargs):
        self._record("head_object", kwargs)
        return {
            "ContentLength": self.size,
            "ETag": '"abc"',
            "ContentType": "application/octet-stream",
            "Metadata": {"run": "test"},
        }

    async def copy_object(self, **kwargs):
        self._record("copy_object", kwargs)
        return {}

    async def create_multipart_upload(self, **kwargs):
        self._record("create_multipart_upload", kwargs)
        return {"UploadId": "upload-1"}

    async def upload_part_copy(self, **kwargs):
        self._record("upload_part_copy", kwargs)
        if kwargs["PartNumber"] == self.fail_on_part:
            raise RuntimeError("part copy failed")
        return {"CopyPartResult": {"ETag": f'"etag-{kwargs["PartNumber"]}"'}}

    async def complete_multipart_upload(self, **kwargs):
        self._record("complete_multipart_upload", kwargs)
        return {}

    async def abort_multipart_upload(self, **kwargs):
        self._record("abort_multipart_upload", kwargs)
        return {}


def make_client(fake: FakeS3, **overrides) -> S3Client:
    client = S3Client(
        multipart_copy_threshold=10 * 1024 * 1024,
        multipart_copy_part_size=5 * 1024 * 1024,
        **overrides,
    )
    client._client = fake  # type: ignore[assignment]
    client.RETRY_DELAY = 0  # type: ignore[misc]
    return client


class TestCopyObject:
    async def test_small_object_uses_single_copy(self):
        fake = FakeS3(size=1024)
        client = make_client(fake)

        await client.copy_object("src", "a.dat", "dst", "a.dat", size=1024)

        assert fake.names() == ["copy_object"]
        assert fake.kwargs_for("copy_object")[0]["CopySource"] == {"Bucket": "src", "Key": "a.dat"}

    async def test_unknown_size_is_resolved_by_head(self):
        fake = FakeS3(size=1024)
        client = make_client(fake)

        await client.copy_object("src", "a.dat", "dst", "a.dat")

        assert fake.names() == ["head_object", "copy_object"]

    async def test_large_object_copied_as_contiguous_parts(self):
        size = 12 * 1024 * 1024  # 5 MiB + 5 MiB + 2 MiB
        fake = FakeS3(size=size)
        client = make_client(fake)

        await client.copy_object("src", "big.dat", "dst", "big.dat", size=size)

        ranges = [kwargs["CopySourceRange"] for kwargs in fake.kwargs_for("upload_part_copy")]
        assert ranges == [
            "bytes=0-5242879",
            "bytes=5242880-10485759",
            "bytes=10485760-12582911",
        ]
        complete = fake.kwargs_for("complete_multipart_upload")[0]
        assert complete["UploadId"] == "upload-1"
        assert complete["MultipartUpload"]["Parts"] == [
            {"PartNumber": 1, "ETag": '"etag-1"'},
            {"PartNumber": 2, "ETag": '"etag-2"'},
            {"PartNumber": 3, "ETag": '"etag-3"'},
        ]

    async def test_multipart_copy_preserves_metadata_headers(self):
        size = 12 * 1024 * 1024
        fake = FakeS3(size=size)
        client = make_client(fake)

        await client.copy_object("src", "big.dat", "dst", "big.dat")

        create = fake.kwargs_for("create_multipart_upload")[0]
        assert create["ContentType"] == "application/octet-stream"
        assert create["Metadata"] == {"run": "test"}

    async def test_part_size_grows_to_respect_part_limit(self):
        # 5 MiB parts would need >10,000 parts for a 100 GiB object.
        size = 100 * 1024 * 1024 * 1024
        fake = FakeS3(size=size)
        client = make_client(fake)

        await client.copy_object("src", "huge.dat", "dst", "huge.dat", size=size)

        parts = fake.kwargs_for("upload_part_copy")
        assert len(parts) <= MAX_MULTIPART_PARTS
        last_range = parts[-1]["CopySourceRange"]
        assert last_range.endswith(str(size - 1))

    async def test_failed_part_aborts_upload_and_raises(self):
        size = 12 * 1024 * 1024
        fake = FakeS3(size=size, fail_on_part=2)
        client = make_client(fake)

        with pytest.raises(RuntimeError):
            await client.copy_object("src", "big.dat", "dst", "big.dat", size=size)

        abort = fake.kwargs_for("abort_multipart_upload")
        assert abort == [{"Bucket": "dst", "Key": "big.dat", "UploadId": "upload-1"}]
        assert "complete_multipart_upload" not in fake.names()
