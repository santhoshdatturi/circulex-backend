import asyncio
import codecs
import io
import logging
import re
import zipfile
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, NoReturn
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

import httpx
import trafilatura
from bs4 import BeautifulSoup, Tag
from markdownify import markdownify as html_to_markdown

from app.core.errors import (
    ErrorCode,
    ExternalServiceFailed,
    UrlAccessBlocked,
    ValidationFailed,
)
from app.core.security import validate_external_http_url

logger = logging.getLogger(__name__)

_REQUEST_TIMEOUT_SECONDS = 30.0
_MAX_REDIRECTS = 5
_MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024  # 25 MB
_MAX_ERROR_PREVIEW_BYTES = 64 * 1024  # 64 KB
_MIN_HTML_TEXT_CHARS = 150
_MIN_PLAIN_TEXT_CHARS = 40

_DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_ACCEPT_HEADER = (
    "application/pdf,"
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document,"
    "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.8"
)
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_DEFAULT_REQUEST_HEADERS = {
    "User-Agent": _DEFAULT_USER_AGENT,
    "Accept": _ACCEPT_HEADER,
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "no-cache",
}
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
_PASSWORD_INPUT_RE = re.compile(r"^password$", re.IGNORECASE)
_ERROR_PAGE_HEADING_RE = re.compile(
    r"^\s*(?:http\s+|error\s+)?(?:403|404|500|502|503)\s*$|"
    r"\b(?:http|error)\s+(?:403|404|500|502|503)\b|"
    r"\b(?:403|404|500|502|503)\s*(?:[-:|]|\s+(?:error|forbidden|not found|"
    r"page not found|bad gateway|service unavailable|internal server error))\b|"
    r"\b(?:page not found|service unavailable|bad gateway|internal server error)\b|"
    r"^\s*(?:not found|forbidden)\s*$",
    re.IGNORECASE,
)

_UNAMBIGUOUS_CHALLENGE_PHRASES = (
    "this question is for testing whether you are a human visitor",
    "prevent automated spam submission",
    "what code is in the image",
    "your support id is",
    "checking your browser before accessing",
    "verify you are human",
    "verifying you are human",
    "enable javascript and cookies to continue",
    "attention required! | cloudflare",
    "cloudflare ray id",
    "pardon our interruption",
    "request unsuccessful. incapsula incident id",
    "powered by imperva",
    "access to this page has been denied",
    "please complete the security check",
)
_CHALLENGE_TITLE_MARKERS = (
    "just a moment",
    "attention required",
    "access denied",
    "security check",
    "bot verification",
    "human verification",
    "ddos protection",
    "are you a robot",
    "captcha",
)
_CHALLENGE_DOM_MARKERS = (
    "cf-browser-verification",
    "cf-turnstile",
    "challenges.cloudflare.com",
    "g-recaptcha",
    "h-captcha",
    "/_incapsula_resource",
    "akam-challenge",
    "ddos-guard",
)
_BOT_BLOCKED_GUIDANCE = (
    "Download the circular manually in your browser and upload the file directly."
)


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
) -> tuple[str, str, BeautifulSoup]:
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
        content_root = _strip_noise_tags(
            BeautifulSoup(str(semantic_root), "html.parser")
        )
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
        raw_content_html = (
            extracted_html
            if extracted_html.strip()
            else str(full_soup.body or full_soup)
        )
        content_root = BeautifulSoup(raw_content_html, "html.parser")
        if not extracted_html.strip():
            _strip_noise_tags(content_root)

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
    return page_title[:255], markdown_body, full_soup


def _normalize_text(text: str) -> str:
    return " ".join(text.split()).lower()


def _unsupported_format(message: str, **context: Any) -> NoReturn:
    raise ValidationFailed(
        message,
        code=ErrorCode.URL_UNSUPPORTED_FORMAT,
        context=context or None,
    )


def _raise_url_blocked(
    summary: str,
    *,
    url: str,
    status: int | None = None,
    reason: str | None = None,
) -> NoReturn:
    context: dict[str, Any] = {"url": url}
    if status is not None:
        context["status"] = status
    if reason is not None:
        context["reason"] = reason
    raise UrlAccessBlocked(f"{summary} {_BOT_BLOCKED_GUIDANCE}", context=context)


def _looks_like_html(content_type: str, raw_bytes: bytes) -> bool:
    if content_type in ("text/html", "application/xhtml+xml"):
        return True
    head = raw_bytes[:512].lstrip()[:256].lower()
    return head.startswith((b"<!doctype html", b"<html", b"<head", b"<body"))


def _is_valid_pdf_bytes(raw_bytes: bytes) -> bool:
    head = raw_bytes[:64].lstrip()
    if not head.startswith(b"%PDF-"):
        return False
    tail = raw_bytes[-4096:].rstrip()[-2048:]
    return b"%%EOF" in tail


def _is_valid_docx_bytes(raw_bytes: bytes) -> bool:
    if not raw_bytes.startswith(b"PK\x03\x04"):
        return False
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
            names = set(archive.namelist())
    except (zipfile.BadZipFile, OSError):
        return False
    return "[Content_Types].xml" in names and "word/document.xml" in names


_BINARY_FORMATS = (
    ("PDF", ".pdf", "application/pdf", _is_valid_pdf_bytes),
    ("DOCX", ".docx", _DOCX_MIME, _is_valid_docx_bytes),
)


def _detect_bot_protection_in_text(normalized_text: str) -> str | None:
    for phrase in _UNAMBIGUOUS_CHALLENGE_PHRASES:
        if phrase in normalized_text:
            return f"challenge phrase matched: {phrase}"
    return None


def _raise_if_blocked_text(text: str, *, final_url: str) -> None:
    challenge_hit = _detect_bot_protection_in_text(_normalize_text(text))
    if challenge_hit is not None:
        _raise_url_blocked(
            "The source website returned a bot-protection or verification notice instead of the circular.",
            url=final_url,
            reason=challenge_hit,
        )


def _raise_if_blocked_html(
    html_text: str,
    *,
    final_url: str,
    status: int | None = None,
    full_soup: BeautifulSoup | None = None,
    markdown_body: str | None = None,
) -> None:
    soup = full_soup or BeautifulSoup(html_text, "html.parser")
    visible_text = _normalize_text(soup.get_text(" ", strip=True))
    reason = _detect_bot_protection_in_text(visible_text)

    if reason is None:
        prose_len = (
            len(markdown_body.strip())
            if markdown_body is not None
            else len(visible_text)
        )
        title_text = (
            _normalize_text(soup.title.get_text(" ", strip=True)) if soup.title else ""
        )
        if prose_len < 1200:
            for marker in _CHALLENGE_TITLE_MARKERS:
                if marker in title_text:
                    reason = f"challenge page title matched: {marker}"
                    break

        if reason is None and prose_len < 1500:
            lowered_html = html_text.lower()
            for dom_marker in _CHALLENGE_DOM_MARKERS:
                if dom_marker in lowered_html:
                    reason = f"challenge DOM marker matched: {dom_marker}"
                    break

        if (
            reason is None
            and prose_len < 600
            and soup.find("input", {"type": _PASSWORD_INPUT_RE}) is not None
            and any(
                tok in visible_text
                for tok in ("sign in", "log in", "login", "password")
            )
        ):
            reason = "login wall detected"

    if reason is None:
        return

    summary = (
        f"The source website blocked automated access to this URL (HTTP {status})."
        if status is not None
        else "The source website returned a bot-protection or verification page instead of the circular."
    )
    _raise_url_blocked(summary, url=final_url, status=status, reason=reason)


def _validate_extracted_html(full_soup: BeautifulSoup, markdown_body: str) -> None:
    stripped_body = markdown_body.strip()
    if len(stripped_body) < 800:
        title_text = (
            " ".join(full_soup.title.get_text(" ", strip=True).split())
            if full_soup.title
            else ""
        )
        h1_tag = full_soup.find("h1")
        h1_text = " ".join(h1_tag.get_text(" ", strip=True).split()) if h1_tag else ""
        if _ERROR_PAGE_HEADING_RE.search(title_text) or _ERROR_PAGE_HEADING_RE.search(
            h1_text
        ):
            _unsupported_format(
                "The URL returned an HTTP error or missing-page notice instead of circular content.",
                title=title_text[:120],
            )

    if len(stripped_body) < 250:
        interactive_controls = sum(
            1
            for tag in full_soup.find_all(["input", "select", "textarea"])
            if str(tag.get("type", "")).strip().lower() != "hidden"
        )
        if interactive_controls >= 2:
            _unsupported_format(
                "The HTML page at the provided URL appears to be an interactive form rather than circular content."
            )

    if len(stripped_body) < _MIN_HTML_TEXT_CHARS:
        _unsupported_format(
            "The HTML page at the provided URL did not contain readable circular content."
        )


async def _read_bounded_bytes(
    resp: httpx.Response,
    *,
    max_bytes: int,
    current_url: str,
    raise_on_limit: bool,
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    async for chunk in resp.aiter_bytes():
        total += len(chunk)
        if total > max_bytes:
            if raise_on_limit:
                raise ValidationFailed(
                    "The document at the provided URL exceeds the 25 MB size limit.",
                    context={"url": current_url, "bytes_read": total},
                )
            remaining = max_bytes - (total - len(chunk))
            if remaining > 0:
                chunks.append(chunk[:remaining])
            break
        chunks.append(chunk)
    return b"".join(chunks)


async def _handle_http_error_response(
    resp: httpx.Response,
    *,
    current_url: str,
    content_type: str,
    charset: str | None,
) -> NoReturn:
    if resp.status_code in (401, 403, 429):
        _raise_url_blocked(
            f"The source website blocked automated access to this URL (HTTP {resp.status_code}).",
            url=current_url,
            status=resp.status_code,
        )

    if resp.status_code in (404, 410):
        raise ExternalServiceFailed(
            f"The circular document was not found at the provided URL (HTTP {resp.status_code}).",
            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
            context={
                "url": current_url,
                "status": resp.status_code,
                "retryable": False,
            },
        )

    preview_bytes = await _read_bounded_bytes(
        resp,
        max_bytes=_MAX_ERROR_PREVIEW_BYTES,
        current_url=current_url,
        raise_on_limit=False,
    )
    if _looks_like_html(content_type, preview_bytes):
        _raise_if_blocked_html(
            _decode_bytes(preview_bytes, charset),
            final_url=current_url,
            status=resp.status_code,
        )

    retryable = resp.status_code == 408 or resp.status_code >= 500
    raise ExternalServiceFailed(
        "Could not download the circular from the provided URL.",
        code=ErrorCode.EXTERNAL_SERVICE_FAILED,
        context={
            "url": current_url,
            "status": resp.status_code,
            "retryable": retryable,
        },
    )


async def _download_with_safe_redirects(initial_url: str) -> _DownloadedPayload:
    current_url = await asyncio.to_thread(validate_public_circular_url, initial_url)

    try:
        async with httpx.AsyncClient(
            timeout=_REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,
        ) as client:
            for _ in range(_MAX_REDIRECTS + 1):
                async with client.stream(
                    "GET", current_url, headers=_DEFAULT_REQUEST_HEADERS
                ) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        location = resp.headers.get("location")
                        if not location:
                            raise ExternalServiceFailed(
                                "Public URL returned an invalid redirect response.",
                                code=ErrorCode.EXTERNAL_SERVICE_FAILED,
                                context={
                                    "url": current_url,
                                    "status": resp.status_code,
                                    "retryable": False,
                                },
                            )
                        current_url = await asyncio.to_thread(
                            validate_public_circular_url,
                            urljoin(current_url, location),
                        )
                        continue

                    content_type, charset = _parse_content_type(
                        resp.headers.get("content-type", "")
                    )
                    if resp.status_code >= 400:
                        await _handle_http_error_response(
                            resp,
                            current_url=current_url,
                            content_type=content_type,
                            charset=charset,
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

                    data = await _read_bounded_bytes(
                        resp,
                        max_bytes=_MAX_DOWNLOAD_BYTES,
                        current_url=current_url,
                        raise_on_limit=True,
                    )
                    return _DownloadedPayload(
                        final_url=current_url,
                        content_type=content_type,
                        charset=charset,
                        disposition_name=_extract_filename_from_disposition(
                            resp.headers.get("content-disposition")
                        ),
                        data=data,
                    )
    except (ValidationFailed, ExternalServiceFailed):
        raise
    except httpx.HTTPError as exc:
        logger.warning("Failed fetching circular URL=%s: %s", current_url, exc)
        raise ExternalServiceFailed(
            "Could not reach or download the circular from the provided URL.",
            code=ErrorCode.EXTERNAL_SERVICE_FAILED,
            context={"url": current_url, "retryable": True},
        ) from exc

    raise ExternalServiceFailed(
        "Public URL exceeded maximum redirect limit.",
        code=ErrorCode.EXTERNAL_SERVICE_FAILED,
        context={"url": initial_url, "retryable": False},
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


def _raise_binary_mismatch(
    *,
    expected_label: str,
    downloaded: _DownloadedPayload,
    is_html: bool,
) -> NoReturn:
    if is_html:
        html_text = _decode_bytes(downloaded.data, downloaded.charset)
        _raise_if_blocked_html(html_text, final_url=downloaded.final_url)
        _unsupported_format(
            f"Unsupported document format at URL: expected a {expected_label} file, but received an HTML page.",
            url=downloaded.final_url,
            content_type=downloaded.content_type,
        )
    decoded_preview = _decode_bytes(
        downloaded.data[:_MAX_ERROR_PREVIEW_BYTES], downloaded.charset
    )
    _raise_if_blocked_text(decoded_preview, final_url=downloaded.final_url)
    _unsupported_format(
        f"Unsupported document format at URL: the downloaded payload is not a valid {expected_label} document.",
        url=downloaded.final_url,
        content_type=downloaded.content_type,
    )


def _convert_response_to_document(
    downloaded: _DownloadedPayload,
) -> FetchedCircularDocument:
    raw_bytes = downloaded.data
    if not raw_bytes:
        _unsupported_format("The provided URL returned an empty response.")

    content_type = downloaded.content_type
    final_url = downloaded.final_url
    base_name = _derive_base_name(final_url, downloaded.disposition_name)
    lower_name = base_name.lower()
    expected_ext = PurePosixPath(lower_name).suffix
    generic_binary = content_type in ("", "application/octet-stream")
    is_html = _looks_like_html(content_type, raw_bytes)
    head_prefix = raw_bytes[:64].lstrip()

    for label, ext, mime_type, is_valid in _BINARY_FORMATS:
        if is_valid(raw_bytes):
            return _passthrough_document(
                base_name=base_name,
                ext=ext,
                mime_type=mime_type,
                data=raw_bytes,
                source_url=final_url,
            )
        if (
            expected_ext == ext
            or content_type == mime_type
            or (ext == ".pdf" and head_prefix.startswith(b"%PDF"))
        ):
            _raise_binary_mismatch(
                expected_label=label,
                downloaded=downloaded,
                is_html=is_html,
            )

    if is_html:
        html_text = _decode_bytes(raw_bytes, downloaded.charset)
        page_title, markdown_body, full_soup = _extract_markdown_from_html(
            html_text, fallback_name=base_name
        )
        _raise_if_blocked_html(
            html_text,
            final_url=final_url,
            full_soup=full_soup,
            markdown_body=markdown_body,
        )
        _validate_extracted_html(full_soup, markdown_body)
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
        _raise_if_blocked_text(decoded, final_url=final_url)
        if len(decoded) < _MIN_PLAIN_TEXT_CHARS:
            _unsupported_format(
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

    _unsupported_format(
        "Unsupported document format at URL. Provide a PDF, DOCX, HTML page, or text/Markdown circular.",
        url=final_url,
        content_type=content_type,
    )


async def fetch_circular_from_url(raw_url: str) -> FetchedCircularDocument:
    """Downloads and normalizes a regulatory circular from a public HTTPS URL."""
    downloaded = await _download_with_safe_redirects(raw_url)
    return await asyncio.to_thread(_convert_response_to_document, downloaded)
