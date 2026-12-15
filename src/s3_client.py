"""Async S3 client wrapper using aiobotocore.

Provides a clean abstraction over S3 operations with pagination handling,
streaming support, and basic retry logic for transient errors.
"""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any, AsyncIterator, List, Optional

import aiobotocore.session
from aiobotocore.client import AioBaseClient
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

# S3 hard limits for multipart uploads.
MAX_MULTIPART_PARTS = 10_000
MIN_PART_SIZE = 5 * 1024 * 1024  # 5 MiB, required for every part but the last
# S3 rejects a single CopyObject above 5 GiB.
MAX_SINGLE_COPY_SIZE = 5 * 1024 * 1024 * 1024

# Object metadata headers that CopyObject preserves implicitly but that a
# multipart copy must re-declare on CreateMultipartUpload.
_COPIED_HEADERS = (
    "ContentType",
    "ContentEncoding",
    "ContentDisposition",
    "ContentLanguage",
    "CacheControl",
)


@dataclass
class S3Object:
    """Represents an S3 object with metadata."""

    key: str
    size: int
    etag: str
    last_modified: datetime


@dataclass
class ObjectMetadata:
    """S3 object metadata from HEAD request."""

    content_length: int
    etag: str
    last_modified: Optional[datetime] = None


class S3Client:
    """Async S3 client wrapper with retry logic and pagination handling."""

    MAX_RETRIES = 3
    RETRY_DELAY = 0.5  # seconds

    def __init__(
        self,
        region: str = "us-east-1",
        endpoint_url: Optional[str] = None,
        use_ssl: bool = True,
        verify_ssl: bool = True,
        connect_timeout: int = 10,
        read_timeout: int = 300,
        max_pool_connections: int = 50,
        multipart_copy_threshold: int = 256 * 1024 * 1024,
        multipart_copy_part_size: int = 256 * 1024 * 1024,
        multipart_copy_concurrency: int = 8,
    ):
        """Initialize S3 client.

        Args:
            region: AWS region
            endpoint_url: Custom S3 endpoint (for MinIO/localstack)
            use_ssl: Use SSL for connections
            verify_ssl: Verify SSL certificates
            connect_timeout: Socket connect timeout in seconds
            read_timeout: Socket read timeout in seconds; a server-side copy of a
                large part holds the connection open until S3 finishes it
            max_pool_connections: Connection pool size; must cover concurrent
                copies multiplied by multipart_copy_concurrency
            multipart_copy_threshold: Objects at or above this size are copied
                with UploadPartCopy instead of a single CopyObject
            multipart_copy_part_size: Target part size for multipart copies
            multipart_copy_concurrency: Max parts copied in parallel per object
        """
        self.region = region
        self.endpoint_url = endpoint_url
        self.use_ssl = use_ssl
        self.verify_ssl = verify_ssl
        self.multipart_copy_threshold = min(multipart_copy_threshold, MAX_SINGLE_COPY_SIZE)
        self.multipart_copy_part_size = max(multipart_copy_part_size, MIN_PART_SIZE)
        self.multipart_copy_concurrency = max(1, multipart_copy_concurrency)
        self._boto_config = BotoConfig(
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            max_pool_connections=max_pool_connections,
            retries={"max_attempts": 3, "mode": "standard"},
        )
        self._session = aiobotocore.session.get_session()
        self._client: Optional[AioBaseClient] = None

    async def _get_client(self) -> AioBaseClient:
        """Get or create the S3 client."""
        if self._client is None:
            self._client = await self._session.create_client(
                "s3",
                region_name=self.region,
                endpoint_url=self.endpoint_url,
                use_ssl=self.use_ssl,
                verify=self.verify_ssl if self.verify_ssl else False,
                config=self._boto_config,
            ).__aenter__()
        return self._client

    async def close(self) -> None:
        """Close the S3 client connection."""
        if self._client is not None:
            await self._client.__aexit__(None, None, None)
            self._client = None

    async def _retry_operation(self, operation, *args, **kwargs):
        """Execute an operation with retry logic for transient errors."""
        last_error = None
        for attempt in range(self.MAX_RETRIES):
            try:
                return await operation(*args, **kwargs)
            except ClientError as e:
                error_code = e.response.get("Error", {}).get("Code", "")
                # Retry on throttling, timeout, or 5xx errors
                if error_code in ["Throttling", "RequestTimeout", "InternalError", "ServiceUnavailable"]:
                    last_error = e
                    logger.warning(f"S3 transient error (attempt {attempt + 1}/{self.MAX_RETRIES}): {e}")
                    await asyncio.sleep(self.RETRY_DELAY * (attempt + 1))
                else:
                    raise
            except Exception as e:
                last_error = e
                logger.warning(f"S3 error (attempt {attempt + 1}/{self.MAX_RETRIES}): {e}")
                await asyncio.sleep(self.RETRY_DELAY * (attempt + 1))

        raise last_error

    async def list_objects_v2(
        self,
        bucket: str,
        prefix: str,
        delimiter: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> AsyncIterator[S3Object]:
        """List objects in a bucket with pagination.

        Args:
            bucket: Bucket name
            prefix: Key prefix to filter by
            delimiter: Optional delimiter for grouping (e.g., '/')
            max_keys: Maximum number of keys to return

        Yields:
            S3Object instances for each matching object
        """
        client = await self._get_client()
        continuation_token = None

        while True:
            kwargs: dict[str, Any] = {
                "Bucket": bucket,
                "Prefix": prefix,
            }
            if delimiter:
                kwargs["Delimiter"] = delimiter
            if max_keys:
                kwargs["MaxKeys"] = max_keys
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token

            response = await self._retry_operation(client.list_objects_v2, **kwargs)

            for obj in response.get("Contents", []):
                yield S3Object(
                    key=obj["Key"],
                    size=obj["Size"],
                    etag=obj["ETag"].strip('"'),
                    last_modified=obj["LastModified"],
                )

            if not response.get("IsTruncated", False):
                break

            continuation_token = response.get("NextContinuationToken")

    async def get_object(self, bucket: str, key: str) -> AsyncIterator[bytes]:
        """Stream an object's content.

        Args:
            bucket: Bucket name
            key: Object key

        Yields:
            Bytes chunks of the object content
        """
        client = await self._get_client()
        response = await self._retry_operation(client.get_object, Bucket=bucket, Key=key)

        async for chunk in response["Body"]:
            yield chunk

    async def get_object_bytes(self, bucket: str, key: str) -> bytes:
        """Get entire object content as bytes.

        Args:
            bucket: Bucket name
            key: Object key

        Returns:
            Complete object content as bytes
        """
        chunks = []
        async for chunk in self.get_object(bucket, key):
            chunks.append(chunk)
        return b"".join(chunks)

    async def put_object(
        self,
        bucket: str,
        key: str,
        body: bytes | str,
        content_type: Optional[str] = None,
    ) -> None:
        """Put an object in S3.

        Args:
            bucket: Bucket name
            key: Object key
            body: Object content (bytes or string)
            content_type: Optional content type
        """
        client = await self._get_client()
        kwargs = {
            "Bucket": bucket,
            "Key": key,
            "Body": body.encode() if isinstance(body, str) else body,
        }
        if content_type:
            kwargs["ContentType"] = content_type

        await self._retry_operation(client.put_object, **kwargs)

    async def copy_object(
        self,
        source_bucket: str,
        source_key: str,
        dest_bucket: str,
        dest_key: str,
        size: Optional[int] = None,
    ) -> None:
        """Copy an object within or between buckets, server-side.

        Objects at or above ``multipart_copy_threshold`` are copied with
        UploadPartCopy. A single CopyObject keeps one HTTP request open for the
        entire server-side copy, so large objects exceed the socket read timeout
        (and S3 rejects CopyObject above 5 GiB outright).

        Args:
            source_bucket: Source bucket name
            source_key: Source object key
            dest_bucket: Destination bucket name
            dest_key: Destination object key
            size: Source object size if already known; avoids an extra HEAD
        """
        head: Optional[dict[str, Any]] = None
        if size is None:
            head = await self._head_object_raw(source_bucket, source_key)
            size = head["ContentLength"]

        if size < self.multipart_copy_threshold:
            client = await self._get_client()
            await self._retry_operation(
                client.copy_object,
                CopySource={"Bucket": source_bucket, "Key": source_key},
                Bucket=dest_bucket,
                Key=dest_key,
            )
            return

        if head is None:
            head = await self._head_object_raw(source_bucket, source_key)

        await self._multipart_copy(source_bucket, source_key, dest_bucket, dest_key, size, head)

    async def _multipart_copy(
        self,
        source_bucket: str,
        source_key: str,
        dest_bucket: str,
        dest_key: str,
        size: int,
        head: dict[str, Any],
    ) -> None:
        """Copy a large object with ranged UploadPartCopy requests."""
        client = await self._get_client()

        # Honour the 10,000-part limit; grow the part size when necessary.
        part_size = max(self.multipart_copy_part_size, math.ceil(size / MAX_MULTIPART_PARTS))
        part_count = math.ceil(size / part_size)

        create_kwargs: dict[str, Any] = {"Bucket": dest_bucket, "Key": dest_key}
        for header in _COPIED_HEADERS:
            if value := head.get(header):
                create_kwargs[header] = value
        if metadata := head.get("Metadata"):
            create_kwargs["Metadata"] = metadata

        create_response = await self._retry_operation(
            client.create_multipart_upload, **create_kwargs
        )
        upload_id = create_response["UploadId"]
        logger.info(
            f"Multipart copy {source_key} -> {dest_key}: "
            f"{size} bytes in {part_count} parts of {part_size} bytes (upload {upload_id})"
        )

        semaphore = asyncio.Semaphore(self.multipart_copy_concurrency)

        async def copy_part(part_number: int) -> dict[str, Any]:
            start = (part_number - 1) * part_size
            end = min(start + part_size, size) - 1
            async with semaphore:
                response = await self._retry_operation(
                    client.upload_part_copy,
                    Bucket=dest_bucket,
                    Key=dest_key,
                    UploadId=upload_id,
                    PartNumber=part_number,
                    CopySource={"Bucket": source_bucket, "Key": source_key},
                    CopySourceRange=f"bytes={start}-{end}",
                )
            return {
                "PartNumber": part_number,
                "ETag": response["CopyPartResult"]["ETag"],
            }

        tasks = [asyncio.ensure_future(copy_part(n)) for n in range(1, part_count + 1)]
        try:
            parts = await asyncio.gather(*tasks)
            await self._retry_operation(
                client.complete_multipart_upload,
                Bucket=dest_bucket,
                Key=dest_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
        except BaseException:
            # Stop in-flight part copies first: a part landing after the abort
            # would resurrect the upload. Then drop it so S3 stops billing parts.
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await client.abort_multipart_upload(
                    Bucket=dest_bucket, Key=dest_key, UploadId=upload_id
                )
            except Exception as abort_error:  # pragma: no cover - best effort
                logger.error(
                    f"Failed to abort multipart upload {upload_id} for {dest_key}: {abort_error}"
                )
            raise

    async def delete_object(self, bucket: str, key: str) -> None:
        """Delete a single object.

        Args:
            bucket: Bucket name
            key: Object key
        """
        client = await self._get_client()
        await self._retry_operation(client.delete_object, Bucket=bucket, Key=key)

    async def delete_objects(self, bucket: str, keys: List[str]) -> None:
        """Delete multiple objects in a batch.

        Args:
            bucket: Bucket name
            keys: List of object keys to delete
        """
        if not keys:
            return

        client = await self._get_client()

        # S3 DeleteObjects supports max 1000 keys per request
        batch_size = 1000
        for i in range(0, len(keys), batch_size):
            batch = keys[i : i + batch_size]
            objects = [{"Key": key} for key in batch]

            response = await self._retry_operation(
                client.delete_objects,
                Bucket=bucket,
                Delete={"Objects": objects, "Quiet": True},
            )

            if errors := response.get("Errors", []):
                for error in errors:
                    logger.error(f"Failed to delete {error['Key']}: {error['Message']}")

    async def _head_object_raw(self, bucket: str, key: str) -> dict[str, Any]:
        """Get the raw HeadObject response, including metadata headers."""
        client = await self._get_client()
        return await self._retry_operation(client.head_object, Bucket=bucket, Key=key)

    async def head_object(self, bucket: str, key: str) -> ObjectMetadata:
        """Get object metadata without downloading content.

        Args:
            bucket: Bucket name
            key: Object key

        Returns:
            ObjectMetadata instance

        Raises:
            ClientError: If object doesn't exist
        """
        response = await self._head_object_raw(bucket, key)

        return ObjectMetadata(
            content_length=response["ContentLength"],
            etag=response["ETag"].strip('"'),
            last_modified=response.get("LastModified"),
        )

    async def object_exists(self, bucket: str, key: str) -> bool:
        """Check if an object exists.

        Args:
            bucket: Bucket name
            key: Object key

        Returns:
            True if object exists, False otherwise
        """
        try:
            await self.head_object(bucket, key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "404":
                return False
            raise
