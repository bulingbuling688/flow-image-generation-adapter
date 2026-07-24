from __future__ import annotations

import ipaddress
import secrets
import socket
import warnings
from dataclasses import dataclass
from io import BytesIO
from typing import Callable
from urllib.parse import urljoin, urlparse

from curl_cffi import CurlOpt, requests
from PIL import Image


ALLOWED_IMAGE_TYPES = {
    "image/jpeg": ("JPEG", "jpg"),
    "image/png": ("PNG", "png"),
    "image/webp": ("WEBP", "webp"),
}
REDIRECT_STATUS_CODES = {301, 302, 303, 307, 308}
MAX_IMAGE_BYTES = 10 * 1024 * 1024
MAX_IMAGE_PIXELS = 40_000_000
MAX_REDIRECTS = 5
CONNECT_TIMEOUT_SECONDS = 5
REQUEST_TIMEOUT_SECONDS = 20


class SafeImageFetchError(RuntimeError):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


@dataclass(frozen=True)
class DownloadedImage:
    data: bytes
    filename: str
    mime_type: str

    def as_image_input(self) -> tuple[bytes, str, str]:
        return self.data, self.filename, self.mime_type


@dataclass(frozen=True)
class ValidatedTarget:
    url: str
    hostname: str
    port: int
    addresses: tuple[str, ...]


Resolver = Callable[..., list[tuple]]
SessionFactory = Callable[..., requests.Session]


def _public_ip(value: str) -> bool:
    try:
        return ipaddress.ip_address(value).is_global
    except ValueError:
        return False


def _normalized_ip(value: str) -> str:
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        return ""


def _resolve_addresses(hostname: str, port: int, resolver: Resolver) -> tuple[str, ...]:
    try:
        records = resolver(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image host could not be resolved.") from exc
    addresses = tuple(dict.fromkeys(str(record[4][0]) for record in records if record[4]))
    if not addresses or any(not _public_ip(address) for address in addresses):
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL points to a blocked network address.")
    return addresses


def validate_public_image_url(url: str, resolver: Resolver = socket.getaddrinfo) -> ValidatedTarget:
    source = str(url or "").strip()
    try:
        parsed = urlparse(source)
        port = parsed.port
    except ValueError as exc:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL is invalid.") from exc
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL must use HTTP or HTTPS.")
    if parsed.username is not None or parsed.password is not None:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL must not contain credentials.")
    hostname = parsed.hostname.rstrip(".").lower()
    if not hostname or "%" in hostname:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image hostname is invalid.")
    try:
        hostname = hostname.encode("idna").decode("ascii")
    except UnicodeError as exc:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image hostname is invalid.") from exc
    if hostname == "localhost" or hostname.endswith((".localhost", ".local")):
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL points to a blocked host.")
    expected_port = 443 if parsed.scheme == "https" else 80
    port = port or expected_port
    if port != expected_port:
        raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image URL uses a blocked port.")
    addresses = _resolve_addresses(hostname, port, resolver)
    return ValidatedTarget(url=source, hostname=hostname, port=port, addresses=addresses)


def _curl_resolve_entry(target: ValidatedTarget) -> str:
    addresses = [f"[{item}]" if ":" in item else item for item in target.addresses]
    return f"{target.hostname}:{target.port}:{','.join(addresses)}"


def pinned_request_options(target: ValidatedTarget) -> dict[object, object]:
    return {
        CurlOpt.PROXY: "",
        CurlOpt.RESOLVE: [_curl_resolve_entry(target)],
    }


def connection_matches_target(response: requests.Response, target: ValidatedTarget) -> bool:
    primary_ip = _normalized_ip(str(getattr(response, "primary_ip", "") or ""))
    allowed_ips = {_normalized_ip(item) for item in target.addresses}
    return bool(primary_ip and primary_ip in allowed_ips and _public_ip(primary_ip))


def _read_limited_body(response: requests.Response, max_bytes: int) -> bytes:
    content_length = str(response.headers.get("content-length") or "").strip()
    if content_length.isdigit() and int(content_length) > max_bytes:
        raise SafeImageFetchError(413, "IMAGE_TOO_LARGE", "Reference image exceeds the size limit.")
    payload = bytearray()
    for chunk in response.iter_content(chunk_size=64 * 1024):
        if not chunk:
            continue
        if len(payload) + len(chunk) > max_bytes:
            raise SafeImageFetchError(413, "IMAGE_TOO_LARGE", "Reference image exceeds the size limit.")
        payload.extend(chunk)
    if not payload:
        raise SafeImageFetchError(422, "INVALID_IMAGE_CONTENT", "Reference image is empty.")
    return bytes(payload)


def _verify_image(payload: bytes, declared_type: str) -> tuple[str, str]:
    expected_format, extension = ALLOWED_IMAGE_TYPES[declared_type]
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(BytesIO(payload)) as image:
                actual_format = str(image.format or "").upper()
                width, height = image.size
                image.verify()
    except (Image.DecompressionBombError, Image.DecompressionBombWarning) as exc:
        raise SafeImageFetchError(413, "IMAGE_TOO_LARGE", "Reference image dimensions exceed the limit.") from exc
    except Exception as exc:
        raise SafeImageFetchError(422, "INVALID_IMAGE_CONTENT", "Reference image content is invalid.") from exc
    if actual_format != expected_format:
        raise SafeImageFetchError(422, "INVALID_IMAGE_CONTENT", "Reference image content does not match its Content-Type.")
    if width <= 0 or height <= 0 or width * height > MAX_IMAGE_PIXELS:
        raise SafeImageFetchError(413, "IMAGE_TOO_LARGE", "Reference image dimensions exceed the limit.")
    return extension, declared_type


def fetch_image(
    url: str,
    *,
    resolver: Resolver = socket.getaddrinfo,
    session_factory: SessionFactory = requests.Session,
    max_bytes: int = MAX_IMAGE_BYTES,
) -> DownloadedImage:
    current_url = str(url or "").strip()
    for redirect_count in range(MAX_REDIRECTS + 1):
        target = validate_public_image_url(current_url, resolver)
        session = session_factory(
            trust_env=False,
            allow_redirects=False,
            curl_options=pinned_request_options(target),
        )
        response = None
        try:
            response = session.get(
                target.url,
                headers={"Accept": "image/png,image/jpeg,image/webp", "User-Agent": "flow-image-generation-adapter"},
                timeout=(CONNECT_TIMEOUT_SECONDS, REQUEST_TIMEOUT_SECONDS),
                allow_redirects=False,
                stream=True,
            )
            if not connection_matches_target(response, target):
                raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image connection used a blocked network address.")
            if response.status_code in REDIRECT_STATUS_CODES:
                location = str(response.headers.get("location") or "").strip()
                if not location or redirect_count >= MAX_REDIRECTS:
                    raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image redirect is invalid or too deep.")
                current_url = urljoin(target.url, location)
                continue
            if not 200 <= response.status_code < 300:
                raise SafeImageFetchError(400, "INVALID_IMAGE_URL", f"Reference image download returned HTTP {response.status_code}.")
            mime_type = str(response.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
            if mime_type not in ALLOWED_IMAGE_TYPES:
                raise SafeImageFetchError(422, "UNSUPPORTED_IMAGE_FORMAT", "Reference image must be PNG, JPEG, or WebP.")
            payload = _read_limited_body(response, max_bytes)
            extension, verified_type = _verify_image(payload, mime_type)
            return DownloadedImage(
                data=payload,
                filename=f"reference_{secrets.token_hex(12)}.{extension}",
                mime_type=verified_type,
            )
        except SafeImageFetchError:
            raise
        except requests.exceptions.Timeout as exc:
            raise SafeImageFetchError(504, "IMAGE_DOWNLOAD_TIMEOUT", "Reference image download timed out.") from exc
        except requests.exceptions.RequestException as exc:
            raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image download failed.") from exc
        finally:
            if response is not None:
                response.close()
            session.close()
    raise SafeImageFetchError(400, "INVALID_IMAGE_URL", "Reference image redirect is too deep.")
