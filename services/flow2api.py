from __future__ import annotations

import base64
import json
import os
import re
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, TypeVar
from urllib.parse import urlparse

from curl_cffi import requests


IMAGE_MODEL_MAP = {
    "gpt-image-2": "gemini-3.1-flash-image-landscape",
}

MARKDOWN_IMAGE_RE = re.compile(r"!\[[^\]]*\]\((https?://[^\s)]+)\)", re.IGNORECASE)


class Flow2APIError(RuntimeError):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        retry_after: float | None = None,
        category: str = "upstream",
        retryable: bool = False,
        upstream_status: int | None = None,
        request_id: str | None = None,
        account_ref: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.retry_after = retry_after
        self.category = str(category or "upstream")
        self.retryable = bool(retryable)
        self.upstream_status = int(upstream_status if upstream_status is not None else status_code)
        self.request_id = str(request_id or "").strip() or None
        self.account_ref = str(account_ref or "").strip() or None

    def public_error(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "code": self.code,
            "category": self.category,
            "message": self.message,
            "retryable": self.retryable,
        }
        if self.retry_after is not None:
            payload["retry_after_seconds"] = self.retry_after
        if self.request_id:
            payload["request_id"] = self.request_id
        return payload


@dataclass(frozen=True)
class FlowGeneratedImage:
    url: str
    model: str
    request_id: str | None = None
    account_ref: str | None = None
    performance: dict[str, Any] | None = None


T = TypeVar("T")


def select_image_model(legacy_model: str) -> str:
    model = IMAGE_MODEL_MAP.get(str(legacy_model or "").strip())
    if not model:
        raise Flow2APIError(400, "UNSUPPORTED_MODEL", "model must be gpt-image-2.")
    return model


def _valid_media_url(value: str) -> bool:
    try:
        parsed = urlparse(str(value or "").strip())
    except ValueError:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def _safe_image_performance(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    allowed_top_level = {
        "token_select_ms",
        "ensure_at_ms",
        "ensure_project_ms",
        "generation_pipeline_ms",
        "total_ms",
    }
    performance: dict[str, Any] = {
        key: item
        for key, item in value.items()
        if key in allowed_top_level and isinstance(item, (int, float)) and not isinstance(item, bool)
    }
    raw_image = value.get("image_generation")
    if isinstance(raw_image, dict):
        allowed_image_fields = {
            "input_image_count",
            "slot_wait_ms",
            "upload_images_ms",
            "generate_api_ms",
            "launch_queue_wait_ms",
            "launch_stagger_wait_ms",
            "upsample_ms",
            "cache_image_ms",
        }
        image_performance = {
            key: item
            for key, item in raw_image.items()
            if key in allowed_image_fields and isinstance(item, (int, float)) and not isinstance(item, bool)
        }
        if image_performance:
            performance["image_generation"] = image_performance
    return performance


def _flow_error_for_status(
    status: int,
    *,
    retry_after: float | None = None,
) -> Flow2APIError:
    mappings = {
        400: ("FLOW2API_INVALID_REQUEST", "Flow2API rejected the request."),
        401: ("FLOW2API_CREDENTIAL_ERROR", "Flow2API credentials are invalid."),
        403: ("FLOW2API_PERMISSION_ERROR", "Flow2API account permission requires manual attention."),
        429: ("FLOW2API_RATE_LIMITED", "Flow2API is rate limited."),
        500: ("FLOW2API_UPSTREAM_ERROR", "Flow2API generation failed."),
        502: ("FLOW2API_UPSTREAM_ERROR", "Flow2API generation failed."),
        503: ("FLOW2API_NO_AVAILABLE_ACCOUNT", "Flow2API has no available account."),
        504: ("FLOW2API_TIMEOUT", "Flow2API generation timed out."),
    }
    code, message = mappings.get(status, ("FLOW2API_UPSTREAM_ERROR", "Flow2API request failed."))
    retryable = status in {429, 500, 502, 503}
    category = {
        400: "validation",
        401: "auth",
        403: "permission",
        429: "rate_limit",
        503: "availability",
        504: "timeout",
    }.get(status, "upstream")
    return Flow2APIError(
        status,
        code,
        message,
        retry_after=retry_after,
        category=category,
        retryable=retryable,
        upstream_status=status,
    )


class Flow2APIClient:
    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        public_host: str | None = None,
        max_concurrency: int | None = None,
        image_timeout_seconds: float | None = None,
        session_factory: Callable[..., requests.Session] = requests.Session,
    ) -> None:
        self.base_url = str(base_url or os.getenv("FLOW2API_BASE_URL") or "http://127.0.0.1:18080").strip().rstrip("/")
        self.api_key = str(api_key or os.getenv("FLOW2API_API_KEY") or "").strip()
        self.public_host = str(public_host or os.getenv("FLOW2API_PUBLIC_HOST") or "flow-image-generation-api.chatapi.fun").strip()
        concurrency = max_concurrency or int(os.getenv("FLOW2API_MAX_CONCURRENCY") or "2")
        self.max_concurrency = max(1, min(int(concurrency), 32))
        self.image_timeout_seconds = float(image_timeout_seconds or os.getenv("FLOW2API_IMAGE_TIMEOUT_SECONDS") or "240")
        self._session_factory = session_factory
        self._slots = threading.BoundedSemaphore(self.max_concurrency)
        self._models_lock = threading.Lock()
        self._models: set[str] = set()
        self._models_checked_at = 0.0

    def _headers(self, *, stream: bool = False) -> dict[str, str]:
        if not self.api_key:
            raise Flow2APIError(503, "FLOW2API_NOT_CONFIGURED", "Flow2API credentials are not configured.")
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
        }
        if self.public_host:
            headers.update({
                "Host": self.public_host,
                "X-Forwarded-Host": self.public_host,
                "X-Forwarded-Proto": "https",
            })
        return headers

    @staticmethod
    def _response_payload(response: requests.Response) -> object:
        try:
            return response.json()
        except Exception:
            return {}

    @staticmethod
    def _retry_after(response: requests.Response) -> float | None:
        value = str(response.headers.get("retry-after") or "").strip()
        try:
            return max(0.0, min(float(value), 120.0)) if value else None
        except ValueError:
            return None

    def _error_from_response(self, response: requests.Response) -> Flow2APIError:
        status = int(response.status_code or 502)
        fallback = _flow_error_for_status(status, retry_after=self._retry_after(response))
        payload = self._response_payload(response)
        error = payload.get("error") if isinstance(payload, dict) else None
        if not isinstance(error, dict):
            return fallback

        try:
            error_status = int(error.get("status_code") or status)
        except (TypeError, ValueError):
            error_status = status
        try:
            upstream_status = int(error.get("upstream_status") or error_status)
        except (TypeError, ValueError):
            upstream_status = error_status
        retry_after_value = error.get("retry_after_seconds")
        if retry_after_value is None:
            retry_after_value = error.get("retry_after")
        try:
            retry_after = float(retry_after_value) if retry_after_value is not None else fallback.retry_after
        except (TypeError, ValueError):
            retry_after = fallback.retry_after
        retryable = error.get("retryable")
        if not isinstance(retryable, bool):
            retryable = fallback.retryable

        code = str(error.get("code") or fallback.code).strip()[:100] or fallback.code
        category = str(error.get("category") or fallback.category).strip()[:50] or fallback.category
        message = str(error.get("message") or fallback.message).strip()[:500] or fallback.message
        request_id = str(error.get("request_id") or "").strip()[:128] or None
        account_ref = str(error.get("account_ref") or "").strip()
        if not re.fullmatch(r"acct_[0-9a-f]{24}", account_ref):
            account_ref = None
        return Flow2APIError(
            error_status,
            code,
            message,
            retry_after=retry_after,
            category=category,
            retryable=retryable,
            upstream_status=upstream_status,
            request_id=request_id,
            account_ref=account_ref,
        )

    def _request_json_once(self, method: str, path: str, *, payload: dict | None = None, timeout: float = 30.0) -> dict:
        session = self._session_factory(trust_env=False)
        response = None
        try:
            response = session.request(
                method,
                f"{self.base_url}{path}",
                headers=self._headers(),
                json=payload,
                timeout=(10.0, timeout),
            )
            if not 200 <= response.status_code < 300:
                raise self._error_from_response(response)
            data = self._response_payload(response)
            if not isinstance(data, dict):
                raise Flow2APIError(502, "FLOW2API_INVALID_RESPONSE", "Flow2API returned an invalid response.")
            return data
        except Flow2APIError:
            raise
        except requests.exceptions.Timeout as exc:
            raise Flow2APIError(504, "FLOW2API_TIMEOUT", "Flow2API generation timed out.") from exc
        except requests.exceptions.RequestException as exc:
            raise Flow2APIError(502, "FLOW2API_UPSTREAM_ERROR", "Flow2API request failed.") from exc
        finally:
            if response is not None:
                response.close()
            session.close()

    @staticmethod
    def _run_with_retries(operation: Callable[[], T]) -> T:
        rate_limit_retries = 0
        server_retries = 0
        while True:
            try:
                return operation()
            except Flow2APIError as exc:
                if exc.status_code == 429 and rate_limit_retries < 3:
                    delay = exc.retry_after if exc.retry_after is not None else min(2 ** rate_limit_retries, 8)
                    rate_limit_retries += 1
                    time.sleep(max(0.1, delay))
                    continue
                if exc.status_code in {500, 502} and server_retries < 1:
                    server_retries += 1
                    time.sleep(1.0)
                    continue
                raise

    def list_models(self, *, force: bool = False) -> set[str]:
        now = time.monotonic()
        with self._models_lock:
            if self._models and not force and now - self._models_checked_at < 300:
                return set(self._models)
            with self._slots:
                data = self._run_with_retries(lambda: self._request_json_once("GET", "/v1/models", timeout=20.0))
            items = data.get("data")
            models = {
                str(item.get("id") or "").strip()
                for item in items
                if isinstance(item, dict) and str(item.get("id") or "").strip()
            } if isinstance(items, list) else set()
            if not models:
                raise Flow2APIError(502, "FLOW2API_INVALID_RESPONSE", "Flow2API returned an empty model catalog.")
            self._models = models
            self._models_checked_at = now
            return set(models)

    def require_model(self, model: str) -> None:
        if model not in self.list_models():
            raise Flow2APIError(503, "FLOW2API_MODEL_UNAVAILABLE", "The configured Flow2API model is unavailable.")

    @staticmethod
    def _content(prompt: str, images: list[tuple[bytes, str, str]]) -> list[dict]:
        content: list[dict] = [{"type": "text", "text": prompt}]
        for image_data, _, mime_type in images:
            encoded = base64.b64encode(image_data).decode("ascii")
            content.append({
                "type": "image_url",
                "image_url": {"url": f"data:{mime_type};base64,{encoded}"},
            })
        return content

    def generate_image(
        self,
        *,
        legacy_model: str,
        prompt: str,
        images: list[tuple[bytes, str, str]],
        request_id: str | None = None,
        exclude_account_refs: list[str] | None = None,
    ) -> FlowGeneratedImage:
        model = select_image_model(legacy_model)
        self.require_model(model)
        payload = {
            "model": model,
            "messages": [{"role": "user", "content": self._content(prompt, images)}],
            "stream": False,
        }
        if request_id:
            payload["request_id"] = str(request_id).strip()
        excluded = [str(item).strip() for item in (exclude_account_refs or []) if str(item).strip()]
        if excluded:
            payload["exclude_account_refs"] = excluded
        with self._slots:
            operation = lambda: self._request_json_once(
                "POST",
                "/v1/chat/completions",
                payload=payload,
                timeout=self.image_timeout_seconds,
            )
            data = operation() if request_id else self._run_with_retries(operation)
        choices = data.get("choices")
        message = choices[0].get("message") if isinstance(choices, list) and choices and isinstance(choices[0], dict) else None
        content = str(message.get("content") or "") if isinstance(message, dict) else ""
        match = MARKDOWN_IMAGE_RE.search(content)
        image_url = match.group(1).strip() if match else ""
        if not _valid_media_url(image_url):
            raise Flow2APIError(
                502,
                "FLOW2API_INVALID_RESPONSE",
                "Flow2API did not return a usable image URL.",
                category="invalid_response",
                retryable=True,
                request_id=request_id,
            )
        metadata = data.get("generation_metadata") if isinstance(data.get("generation_metadata"), dict) else {}
        account_ref = str(metadata.get("account_ref") or "").strip()
        if not re.fullmatch(r"acct_[0-9a-f]{24}", account_ref):
            account_ref = None
        returned_request_id = str(metadata.get("request_id") or "").strip()[:128] or None
        performance = _safe_image_performance(metadata.get("performance"))
        return FlowGeneratedImage(
            url=image_url,
            model=model,
            request_id=returned_request_id,
            account_ref=account_ref,
            performance=performance or None,
        )

flow2api_client = Flow2APIClient()
