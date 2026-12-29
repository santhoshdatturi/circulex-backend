import inspect
import logging
from typing import IO, Union

from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

from app.core.config import settings
from app.infrastructure.providers.s3 import get_s3_base_url, get_s3_client

from .enums import StorageScope
from .errors import (
    StorageAuthError,
    StorageBackendError,
    StorageDeleteError,
    StorageDownloadError,
    StorageNotFoundError,
    StorageUploadError,
)

logger = logging.getLogger(__name__)


def _guess_mime_type(data: bytes) -> str:
    if data.startswith(b"%PDF"):
        return "application/pdf"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8"):
        return "image/jpeg"
    return "application/octet-stream"


async def _read_bytes(file_stream: Union[bytes, IO[bytes]]) -> bytes:
    if isinstance(file_stream, (bytes, bytearray, memoryview)):
        return bytes(file_stream)

    if hasattr(file_stream, "read"):
        data = file_stream.read()
        if inspect.isawaitable(data):
            data = await data
        if isinstance(data, str):
            data = data.encode()
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("file_stream.read() must return bytes.")
        return bytes(data)

    raise TypeError("file_stream must be bytes or a file-like object.")


def _build_key(scope: StorageScope, object_key: str) -> str:
    return f"{scope.value}/{object_key}"


def _map_s3_error(error: Exception, *, operation: str):
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "")
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in (
            "AccessDenied",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
            "AuthFailure",
        ) or status in (401, 403):
            return StorageAuthError
        if code in ("NoSuchKey", "NotFound", "NoSuchBucket") or status == 404:
            return StorageNotFoundError
        if status and status >= 500:
            return StorageBackendError
    if isinstance(error, NoCredentialsError):
        return StorageAuthError
    if isinstance(error, BotoCoreError):
        return StorageBackendError
    if operation == "upload":
        return StorageUploadError
    if operation == "download":
        return StorageDownloadError
    if operation == "delete":
        return StorageDeleteError
    return StorageBackendError


async def upload(
    file_stream: Union[bytes, IO[bytes]],
    object_key: str,
    scope: StorageScope,
    mime_type: str | None = None,
) -> str:
    """Upload a file to S3 storage and return its accessible URL."""
    try:
        data = await _read_bytes(file_stream)
        content_type = mime_type or _guess_mime_type(data)
        key = _build_key(scope, object_key)
        async with get_s3_client() as s3:
            await s3.put_object(
                Bucket=settings.AWS_S3_BUCKET_NAME,
                Key=key,
                Body=data,
                ContentType=content_type,
            )
        return f"{get_s3_base_url()}/{key}"
    except TypeError as exc:
        raise StorageUploadError("Invalid file stream.") from exc
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (ClientError, BotoCoreError) as exc:
        error_type = _map_s3_error(exc, operation="upload")
        raise error_type("Failed to upload file.") from exc


async def generate_upload_url(
    object_key: str,
    scope: StorageScope,
    mime_type: str | None = None,
    expires_in_seconds: int = 3600,
) -> str:
    """Generates an S3 pre-signed PUT URL for uploading an object."""
    try:
        key = _build_key(scope, object_key)
        params: dict[str, str] = {
            "Bucket": settings.AWS_S3_BUCKET_NAME,
            "Key": key,
        }
        if mime_type:
            params["ContentType"] = mime_type
        async with get_s3_client() as s3:
            url = await s3.generate_presigned_url(
                "put_object",
                Params=params,
                ExpiresIn=expires_in_seconds,
            )
            return str(url)
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (ClientError, BotoCoreError) as exc:
        error_type = _map_s3_error(exc, operation="upload")
        raise error_type("Failed to generate upload url.") from exc


async def generate_download_url(
    object_key: str,
    scope: StorageScope,
    filename: str | None = None,
    expires_in_seconds: int = 3600,
) -> str:
    """Generates an S3 pre-signed GET URL for downloading an object."""
    try:
        key = _build_key(scope, object_key)
        params: dict[str, str] = {
            "Bucket": settings.AWS_S3_BUCKET_NAME,
            "Key": key,
        }
        if filename:
            safe_disp = (
                filename.replace('"', "")
                .replace("\\", "")
                .replace("\r", "")
                .replace("\n", "")
            ).strip() or "document"
            params["ResponseContentDisposition"] = f'attachment; filename="{safe_disp}"'
        async with get_s3_client() as s3:
            url = await s3.generate_presigned_url(
                "get_object",
                Params=params,
                ExpiresIn=expires_in_seconds,
            )
            return str(url)
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (ClientError, BotoCoreError) as exc:
        error_type = _map_s3_error(exc, operation="download")
        raise error_type("Failed to generate download url.") from exc


async def exists(object_key: str, scope: StorageScope) -> bool:
    """Return True if an object exists in S3, False if missing (404/NoSuchKey)."""
    try:
        key = _build_key(scope, object_key)
        async with get_s3_client() as s3:
            await s3.head_object(
                Bucket=settings.AWS_S3_BUCKET_NAME,
                Key=key,
            )
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return False
        error_type = _map_s3_error(exc, operation="download")
        raise error_type("Failed to check object existence.") from exc
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (BotoCoreError, Exception) as exc:
        raise StorageBackendError("Failed to check object existence.") from exc


async def download(object_key: str, scope: StorageScope) -> bytes | None:
    """Download an object from S3."""
    try:
        key = _build_key(scope, object_key)
        async with get_s3_client() as s3:
            resp = await s3.get_object(
                Bucket=settings.AWS_S3_BUCKET_NAME,
                Key=key,
            )
            async with resp["Body"] as stream:
                data = await stream.read()
            if isinstance(data, str):
                return data.encode()
            return data
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchKey", "NotFound") or status == 404:
            return None
        error_type = _map_s3_error(exc, operation="download")
        raise error_type("Failed to download file.") from exc
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (BotoCoreError, Exception) as exc:
        raise StorageBackendError("Failed to download file.") from exc


async def delete(scope: StorageScope, object_key: str) -> None:
    """Delete an object from S3."""
    try:
        key = _build_key(scope, object_key)
        async with get_s3_client() as s3:
            await s3.delete_object(
                Bucket=settings.AWS_S3_BUCKET_NAME,
                Key=key,
            )
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (ClientError, BotoCoreError) as exc:
        error_type = _map_s3_error(exc, operation="delete")
        raise error_type("Failed to delete file.") from exc


async def delete_many(
    object_keys: list[str],
    scope: StorageScope = StorageScope.CIRCULAR,
) -> list[str]:
    """Delete multiple files in S3 using bulk delete."""
    if not object_keys:
        return []
    try:
        deleted_ids: list[str] = []
        async with get_s3_client() as s3:
            batch_size = 1000
            for i in range(0, len(object_keys), batch_size):
                batch = object_keys[i : i + batch_size]
                objects = [{"Key": _build_key(scope, key)} for key in batch]
                resp = await s3.delete_objects(
                    Bucket=settings.AWS_S3_BUCKET_NAME,
                    Delete={"Objects": objects, "Quiet": False},
                )
                deleted_keys = {
                    item["Key"] for item in resp.get("Deleted", []) if "Key" in item
                }
                for key in batch:
                    if _build_key(scope, key) in deleted_keys:
                        deleted_ids.append(key)

                for err in resp.get("Errors", []):
                    logger.error(
                        "S3 delete_objects failed for key=%s: code=%s message=%s",
                        err.get("Key"),
                        err.get("Code"),
                        err.get("Message"),
                    )
        return deleted_ids
    except ValueError as exc:
        raise StorageBackendError("Storage configuration error.") from exc
    except (ClientError, BotoCoreError) as exc:
        error_type = _map_s3_error(exc, operation="delete")
        raise error_type("Failed to delete files.") from exc
