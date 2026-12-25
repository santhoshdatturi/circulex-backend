import asyncio
import codecs
import logging
import re
from dataclasses import dataclass
from pathlib import PurePosixPath
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

import httpx
import trafilatura
from bs4 import BeautifulSoup, Tag
from markdownify import markdownify as html_to_markdown

from app.core.config import settings
from app.core.errors import ErrorCode, ExternalServiceFailed, ValidationFailed
from app.core.security import validate_external_http_url

logger = logging.getLogger(__name__)

_REQUEST_TIMEOUT_SECONDS = 30.0
_MAX_REDIRECTS = 5
_MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024  # 25 MB
_MIN_EXTRACTED_TEXT_CHARS = 40

_ACCEPT_HEADER = (
    "application/pdf,text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.8"
)
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_NOISE_TAGS = (
    "script",
    "style",
    "noscript",
    "svg",
    "nav",
    "footer",
    "aside",
    "template",
)
_FILENAME_DISPOSITION_RE = re.compile(
    r"""filename\*?=(?:[A-Za-z0-9_-]+'[A-Za-z0-9_-]*'|")?([^";\r\n]+)""",
    re.IGNORECASE,
)
_CHARSET_RE = re.compile(r"""charset\s*=\s*["']?([A-Za-z0-9._-]+)""", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class FetchedCircularDocument:
    """Normalized regulatory circular downloaded from a public URL."""

    filename: str
    mime_type: str
    data: bytes
    inferred_title: str
    source_url: str


@dataclass(frozen=True, slots=True)
class _DownloadedPayload:
    final_url: str
    content_type: str
    charset: str | None
    disposition_name: str | None
    data: bytes


def _build_user_agent() -> str:
    backend_url = settings.BACKEND_API_URL.strip().rstrip("/")
    if backend_url:
        return f"Mozilla/5.0 (compatible; CirculexBot/1.0; +{backend_url})"
    return "Mozilla/5.0 (compatible; CirculexBot/1.0)"


def validate_public_circular_url(raw_url: str) -> str:
    """Validates and normalizes a public circular HTTPS URL against SSRF targets."""
    cleaned = raw_url.strip()
    if not cleaned:
        raise ValidationFailed("A public circular URL is required.")
    parts = urlsplit(cleaned)
    # Strip benign browser fragment (#page=1, etc.) before SSRF validation
    without_fragment = urlunsplit(
        (parts.scheme, parts.netloc, parts.path, parts.query, "")
    )
    try:
        return validate_external_http_url(without_fragment)
    except ValueError as exc:
        raise ValidationFailed(
            "Invalid or disallowed public URL. Provide an external HTTPS URL.",
            context={"url": raw_url, "reason": str(exc)},
        ) from exc


def infer_fallback_title_from_url(raw_url: str) -> str:
    """Derives a temporary human-readable circular title from a URL before download."""
    return _humanize_title(_derive_base_name(raw_url, None))


def _extract_filename_from_disposition(header_value: str | None) -> str | None:
    if not header_value:
        return None
    match = _FILENAME_DISPOSITION_RE.search(header_value)
    if not match:
        return None
    candidate = unquote(match.group(1).strip()).strip("'\"")
    return PurePosixPath(candidate).name or None


def _parse_content_type(header_value: str) -> tuple[str, str | None]:
    media_type = header_value.split(";", 1)[0].strip().lower()
    charset_match = _CHARSET_RE.search(header_value)
    if not charset_match:
        return media_type, None
    charset = charset_match.group(1).strip()
    try:
        codecs.lookup(charset)
    except LookupError:
        return media_type, None
    return media_type, charset


def _decode_bytes(raw_bytes: bytes, charset: str | None) -> str:
    return raw_bytes.decode(charset or "utf-8", errors="replace")


def _derive_base_name(final_url: str, disposition_name: str | None) -> str:
    if disposition_name:
        return disposition_name
    parsed = urlsplit(final_url)
    path_name = PurePosixPath(unquote(parsed.path)).name
    if path_name:
        return path_name
    host = (parsed.hostname or "circular").replace(".", "-")
    return f"{host}-circular"


def _humanize_title(raw_name: str) -> str:
    stem = PurePosixPath(raw_name).stem or raw_name
    cleaned = re.sub(r"[-_]+", " ", stem).strip()
    return (cleaned or "Regulatory Circular")[:255]


def _ensure_extension(filename: str, ext: str) -> str:
    if filename.lower().endswith(ext.lower()):
        return filename[:255]
    stem = PurePosixPath(filename).stem or "circular"
    return f"{stem[: 255 - len(ext)]}{ext}"


def _strip_noise_tags(root: Tag) -> Tag:
    for tag in root(_NOISE_TAGS):
        tag.decompose()
    return root


def _unwrap_layout_tables(root: Tag) -> None:
    """Unwraps outer/single-column HTML layout tables while preserving data tables."""
    for table in list(root.find_all("table")):
        direct_rows = [
            row for row in table.find_all("tr") if row.find_parent("table") is table
        ]
        max_cols = max(
            (len(r.find_all(["td", "th"], recursive=False)) for r in direct_rows),
            default=0,
        )
        if max_cols <= 1 or table.find(["table", "h1", "h2", "h3"]):
            table.unwrap()
    for tag in root.find_all(["tbody", "thead", "tfoot", "tr", "td", "th"]):
        if tag.find_parent("table") is None:
            tag.unwrap()


def _extract_markdown_from_html(
    html_text: str, *, fallback_name: str
) -> tuple[str, str]:
    """
    Extracts main regulatory content from HTML into Markdown using BeautifulSoup +
    markdownify, falling back to Trafilatura boilerplate extraction for non-semantic pages.
    """
    full_soup = BeautifulSoup(html_text, "html.parser")
    raw_html_title = (
        " ".join(full_soup.title.get_text(" ", strip=True).split())
        if full_soup.title
        else ""
    )

    semantic_root = full_soup.find(["main", "article"])
    if semantic_root is not None:
        content_root = _strip_noise_tags(semantic_root)
    else:
        extracted_html = (
            trafilatura.extract(
                html_text,
                output_format="html",
                include_tables=True,
                include_links=True,
                favor_recall=True,
            )
            or ""
        )
        if extracted_html.strip():
            content_root = BeautifulSoup(extracted_html, "html.parser")
        else:
            content_root = _strip_noise_tags(full_soup.body or full_soup)

    _unwrap_layout_tables(content_root)
    markdown_body = html_to_markdown(
        str(content_root),
        heading_style="ATX",
        strip=["img"],
    )
    markdown_body = re.sub(r"\n{3,}", "\n\n", markdown_body).strip()

    if raw_html_title:
        page_title = raw_html_title
    else:
        meta = trafilatura.extract_metadata(html_text)
        meta_title = (meta.title or "").strip() if meta is not None else ""
        page_title = meta_title or _humanize_title(fallback_name)
    return page_title[:255], markdown_body


async def _download_with_safe_redirects(initial_url: str) -> _DownloadedPayload:
    current_url = await asyncio.to_thread(validate_public_circular_url, initial_url)
    headers = {"User-Agent": _build_user_agent(), "Accept": _ACCEPT_HEADER}

    try:
        async with httpx.AsyncClient(
            timeout=_REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,
        ) as client:
            for _ in range(_MAX_REDIRECTS + 1):
                async with client.stream("GET", current_url, headers=headers) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        location = resp.headers.get("location")
                        if not location:
                            raise ExternalServiceFailed(
                                "Public URL returned an invalid redirect response.",
                                code=ErrorCode.EXTERNAL_SERVICE_FAILED,
                                context={
                                    "url": current_url,
                                    "status": resp.status_code,
                                },
                            )
                        current_url = await asyncio.to_thread(
                            validate_public_circular_url,
                            urljoin(current_url, location),
                        )
                        continue

                    if resp.status_code >= 400:
                        raise ExternalServiceFailed(
                            "Could not download the circular from the provided URL.",
                            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
                            context={"url": current_url, "status": resp.status_code},
                        )

                    content_length = resp.headers.get("content-length")
                    if (
                        content_length
                        and content_length.isdigit()
                        and int(content_length) > _MAX_DOWNLOAD_BYTES
                    ):
                        raise ValidationFailed(
                            "The document at the provided URL exceeds the 25 MB size limit.",
                            context={
                                "url": current_url,
                                "content_length": int(content_length),
                            },
                        )

                    chunks: list[bytes] = []
                    total = 0
                    async for chunk in resp.aiter_bytes():
                        total += len(chunk)
                        if total > _MAX_DOWNLOAD_BYTES:
                            raise ValidationFailed(
                                "The document at the provided URL exceeds the 25 MB size limit.",
                                context={"url": current_url, "bytes_read": total},
                            )
                        chunks.append(chunk)

                    content_type, charset = _parse_content_type(
                        resp.headers.get("content-type", "")
                    )
                    return _DownloadedPayload(
                        final_url=current_url,
                        content_type=content_type,
                        charset=charset,
                        disposition_name=_extract_filename_from_disposition(
                            resp.headers.get("content-disposition")
                        ),
                        data=b"".join(chunks),
                    )
    except (ValidationFailed, ExternalServiceFailed):
        raise
    except httpx.HTTPError as exc:
        logger.warning("Failed fetching circular URL=%s: %s", current_url, exc)
        raise ExternalServiceFailed(
            "Could not reach or download the circular from the provided URL.",
            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
            context={"url": current_url},
        ) from exc

    raise ExternalServiceFailed(
        "Public URL exceeded maximum redirect limit.",
        code=ErrorCode.EXTERNAL_SERVICE_FAILED,
        context={"url": initial_url},
    )


def _passthrough_document(
    *,
    base_name: str,
    ext: str,
    mime_type: str,
    data: bytes,
    source_url: str,
) -> FetchedCircularDocument:
    filename = _ensure_extension(base_name, ext)
    return FetchedCircularDocument(
        filename=filename,
        mime_type=mime_type,
        data=data,
        inferred_title=_humanize_title(filename),
        source_url=source_url,
    )


def _convert_response_to_document(
    downloaded: _DownloadedPayload,
) -> FetchedCircularDocument:
    raw_bytes = downloaded.data
    if not raw_bytes:
        raise ValidationFailed("The provided URL returned an empty response.")

    content_type = downloaded.content_type
    final_url = downloaded.final_url
    base_name = _derive_base_name(final_url, downloaded.disposition_name)
    lower_name = base_name.lower()
    stripped_head = raw_bytes.lstrip()[:256]
    generic_binary = content_type in ("", "application/octet-stream")

    if (
        stripped_head.startswith(b"%PDF")
        or content_type == "application/pdf"
        or (generic_binary and lower_name.endswith(".pdf"))
    ):
        return _passthrough_document(
            base_name=base_name,
            ext=".pdf",
            mime_type="application/pdf",
            data=raw_bytes,
            source_url=final_url,
        )

    if content_type == _DOCX_MIME or (generic_binary and lower_name.endswith(".docx")):
        return _passthrough_document(
            base_name=base_name,
            ext=".docx",
            mime_type=_DOCX_MIME,
            data=raw_bytes,
            source_url=final_url,
        )

    if content_type in (
        "text/html",
        "application/xhtml+xml",
    ) or stripped_head.lower().startswith((b"<!doctype html", b"<html")):
        html_text = _decode_bytes(raw_bytes, downloaded.charset)
        page_title, markdown_body = _extract_markdown_from_html(
            html_text, fallback_name=base_name
        )
        if len(markdown_body.strip()) < _MIN_EXTRACTED_TEXT_CHARS:
            raise ValidationFailed(
                "The HTML page at the provided URL did not contain readable circular content."
            )
        doc_markdown = f"# {page_title}\n\nSource URL: {final_url}\n\n{markdown_body}\n"
        filename = _ensure_extension(base_name, ".md")
        return FetchedCircularDocument(
            filename=filename,
            mime_type="text/markdown",
            data=doc_markdown.encode("utf-8"),
            inferred_title=page_title,
            source_url=final_url,
        )

    if content_type in ("text/plain", "text/markdown", "text/x-markdown") or (
        generic_binary and lower_name.endswith((".txt", ".md"))
    ):
        decoded = _decode_bytes(raw_bytes, downloaded.charset).strip()
        if len(decoded) < _MIN_EXTRACTED_TEXT_CHARS:
            raise ValidationFailed(
                "The text document at the provided URL did not contain enough content."
            )
        is_markdown = content_type in (
            "text/markdown",
            "text/x-markdown",
        ) or lower_name.endswith(".md")
        return _passthrough_document(
            base_name=base_name,
            ext=".md" if is_markdown else ".txt",
            mime_type="text/markdown" if is_markdown else "text/plain",
            data=decoded.encode("utf-8"),
            source_url=final_url,
        )

    raise ValidationFailed(
        "Unsupported document format at URL. Provide a PDF, DOCX, HTML page, or text/Markdown circular.",
        context={"url": final_url, "content_type": content_type},
    )


async def fetch_circular_from_url(raw_url: str) -> FetchedCircularDocument:
    """Downloads and normalizes a regulatory circular from a public HTTPS URL."""
    downloaded = await _download_with_safe_redirects(raw_url)
    return await asyncio.to_thread(_convert_response_to_document, downloaded)
