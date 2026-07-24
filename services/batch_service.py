from __future__ import annotations

import asyncio
from contextlib import closing
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import time
from typing import Any, Callable

from fastapi import HTTPException
from PIL import Image

from services.settings import DATA_DIR
from services.flow2api import (
    Flow2APIClient,
    Flow2APIError,
    flow2api_client,
    select_image_model,
)
from services.image_storage import ImageStorageError, ImageStorageService, image_storage_service
from services.safe_image_fetcher import DownloadedImage, SafeImageFetchError, fetch_image


STORYBOARD_BATCH_DB = DATA_DIR / "storyboard_batches.sqlite3"
TERMINAL_BATCH_STATUSES = {"succeeded", "partial", "failed", "cancelled"}
TERMINAL_ITEM_STATUSES = {"succeeded", "failed", "cancelled"}
MAX_TOTAL_REFERENCE_BYTES = 25 * 1024 * 1024
FINGERPRINT_VERSION = "storyboard-batch-v1"
QUEUE_FULL_RETRY_AFTER_SECONDS = 10


class StoryboardBatchError(RuntimeError):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        retry_after_seconds: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.retry_after_seconds = retry_after_seconds


def _now() -> float:
    return time.time()


def _canonical_hash(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _combine_prompt(prompt: str, negative_prompt: str) -> str:
    positive = str(prompt or "").strip()
    negative = str(negative_prompt or "").strip()
    return f"{positive}\n\nNegative constraints: {negative}" if negative else positive


def _decode_json_list(value: object) -> list[str]:
    try:
        parsed = json.loads(str(value or "[]"))
    except (TypeError, ValueError, json.JSONDecodeError):
        return []
    return [str(item) for item in parsed if str(item).strip()] if isinstance(parsed, list) else []


def _image_dimensions(payload: bytes) -> tuple[int, int]:
    try:
        with Image.open(BytesIO(payload)) as image:
            image.load()
            width, height = image.size
    except Exception as exc:
        raise StoryboardBatchError(
            502,
            "OUTPUT_INVALID_IMAGE",
            "Generated image dimensions could not be verified.",
        ) from exc
    if width <= 0 or height <= 0:
        raise StoryboardBatchError(
            502,
            "OUTPUT_INVALID_IMAGE",
            "Generated image dimensions are invalid.",
        )
    return width, height


class StoryboardBatchService:
    def __init__(
        self,
        *,
        db_path: Path = STORYBOARD_BATCH_DB,
        flow_client: Flow2APIClient = flow2api_client,
        image_storage: ImageStorageService = image_storage_service,
        image_fetcher: Callable[..., DownloadedImage] = fetch_image,
        content_checker: Callable[[str], Any] = lambda _prompt: None,
        worker_count: int | None = None,
        max_attempts: int | None = None,
        queue_max_items: int | None = None,
        long_poll_max_seconds: int | None = None,
        retry_delay_cap_seconds: float | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.flow_client = flow_client
        self.image_storage = image_storage
        self.image_fetcher = image_fetcher
        self.content_checker = content_checker
        self.worker_count = max(
            1,
            min(int(worker_count or os.getenv("COZE_IMAGE_BATCH_WORKERS") or "2"), 16),
        )
        self.max_attempts = max(
            1,
            min(int(max_attempts or os.getenv("COZE_IMAGE_ITEM_MAX_ATTEMPTS") or "3"), 10),
        )
        self.queue_max_items = max(
            1,
            min(int(queue_max_items or os.getenv("COZE_IMAGE_QUEUE_MAX_ITEMS") or "200"), 10000),
        )
        self.long_poll_max_seconds = max(
            1,
            min(int(long_poll_max_seconds or os.getenv("COZE_IMAGE_LONG_POLL_MAX_SECONDS") or "50"), 50),
        )
        configured_retry_cap = (
            retry_delay_cap_seconds
            if retry_delay_cap_seconds is not None
            else float(os.getenv("COZE_IMAGE_RETRY_DELAY_CAP_SECONDS") or "120")
        )
        self.retry_delay_cap_seconds = max(0.0, min(float(configured_retry_cap), 300.0))
        self._workers: list[asyncio.Task] = []
        self._wake_event: asyncio.Event | None = None
        self._reference_lock: asyncio.Lock | None = None
        self._reference_tasks: dict[str, asyncio.Task[list[tuple[bytes, str, str]]]] = {}
        self._queue_paused_until = 0.0
        self._initialize_database()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 30000")
        return connection

    def _initialize_database(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS storyboard_batches (
                    batch_id TEXT PRIMARY KEY,
                    owner_id TEXT NOT NULL,
                    idempotency_hash TEXT NOT NULL DEFAULT '',
                    request_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    requested_model TEXT NOT NULL,
                    resolved_model TEXT NOT NULL,
                    requested_size TEXT NOT NULL,
                    quality TEXT NOT NULL,
                    output_format TEXT NOT NULL,
                    reference_images_json TEXT NOT NULL,
                    base_url TEXT NOT NULL,
                    total_count INTEGER NOT NULL,
                    queued_count INTEGER NOT NULL,
                    running_count INTEGER NOT NULL,
                    succeeded_count INTEGER NOT NULL,
                    failed_count INTEGER NOT NULL,
                    force_new INTEGER NOT NULL DEFAULT 0,
                    last_dispatched_at REAL,
                    revision INTEGER NOT NULL DEFAULT 1,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL
                );

                CREATE UNIQUE INDEX IF NOT EXISTS ux_storyboard_batch_idempotency
                ON storyboard_batches(idempotency_hash)
                WHERE idempotency_hash <> '';

                CREATE INDEX IF NOT EXISTS ix_storyboard_batch_dedupe
                ON storyboard_batches(owner_id, request_fingerprint, created_at DESC);

                CREATE TABLE IF NOT EXISTS storyboard_batch_items (
                    item_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id TEXT NOT NULL REFERENCES storyboard_batches(batch_id) ON DELETE CASCADE,
                    position INTEGER NOT NULL,
                    variant_id INTEGER NOT NULL,
                    item_fingerprint TEXT NOT NULL,
                    prompt TEXT NOT NULL,
                    negative_prompt TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL,
                    storage_attempt INTEGER NOT NULL DEFAULT 0,
                    upstream_request_id TEXT,
                    upstream_generation_id TEXT,
                    upstream_submitted INTEGER NOT NULL DEFAULT 0,
                    selected_account_ref TEXT,
                    excluded_account_refs_json TEXT NOT NULL DEFAULT '[]',
                    next_retry_at REAL,
                    temporary_url TEXT,
                    permanent_url TEXT,
                    requested_size TEXT NOT NULL,
                    actual_width INTEGER,
                    actual_height INTEGER,
                    mime_type TEXT,
                    error_code TEXT,
                    error_category TEXT,
                    error_message TEXT,
                    retryable INTEGER NOT NULL DEFAULT 0,
                    queue_entered_at REAL NOT NULL,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    updated_at REAL NOT NULL,
                    completed_at REAL,
                    UNIQUE(batch_id, variant_id),
                    UNIQUE(batch_id, position)
                );

                CREATE INDEX IF NOT EXISTS ix_storyboard_items_queue
                ON storyboard_batch_items(status, next_retry_at, batch_id, position);

                CREATE TABLE IF NOT EXISTS storyboard_batch_attempts (
                    attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id TEXT NOT NULL,
                    variant_id INTEGER NOT NULL,
                    attempt INTEGER NOT NULL,
                    request_id TEXT NOT NULL,
                    account_ref TEXT,
                    status TEXT NOT NULL,
                    error_code TEXT,
                    error_category TEXT,
                    retryable INTEGER NOT NULL DEFAULT 0,
                    started_at REAL NOT NULL,
                    completed_at REAL
                );

                CREATE TABLE IF NOT EXISTS storyboard_batch_retries (
                    retry_hash TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    owner_id TEXT NOT NULL,
                    request_fingerprint TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )

    @staticmethod
    def request_fingerprint(payload: dict[str, Any]) -> str:
        fingerprint_payload = {
            "version": FINGERPRINT_VERSION,
            "compiled_prompts": payload["compiled_prompts"],
            "image_urls": payload["image_urls"],
            "requested_model": payload["model"],
            "resolved_model": select_image_model(payload["model"]),
            "size": payload["size"],
            "quality": payload["quality"],
            "output_format": payload["output_format"],
        }
        return _canonical_hash(fingerprint_payload)

    @staticmethod
    def _idempotency_hash(owner_id: str, request_id: str) -> str:
        return hashlib.sha256(f"{owner_id}\0{request_id}".encode("utf-8")).hexdigest()

    def create_batch(
        self,
        *,
        owner_id: str,
        payload: dict[str, Any],
        batch_id_prefix: str = "sb",
    ) -> tuple[dict[str, Any], bool]:
        now = _now()
        fingerprint = self.request_fingerprint(payload)
        explicit_request_id = str(payload.get("batch_request_id") or "").strip()
        idempotency_hash = (
            self._idempotency_hash(owner_id, explicit_request_id)
            if explicit_request_id
            else ""
        )
        force_new = bool(payload.get("force_new"))
        compiled_prompts = list(payload["compiled_prompts"])
        resolved_model = select_image_model(payload["model"])

        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                existing = None
                if idempotency_hash:
                    existing = connection.execute(
                        "SELECT batch_id, request_fingerprint FROM storyboard_batches WHERE idempotency_hash = ?",
                        (idempotency_hash,),
                    ).fetchone()
                    if existing and existing["request_fingerprint"] != fingerprint:
                        raise StoryboardBatchError(
                            409,
                            "BATCH_IDEMPOTENCY_CONFLICT",
                            "batch_request_id was already used with a different request.",
                        )
                elif not force_new:
                    existing = connection.execute(
                        """
                        SELECT batch_id, request_fingerprint
                        FROM storyboard_batches
                        WHERE owner_id = ? AND request_fingerprint = ? AND created_at >= ?
                        ORDER BY created_at DESC
                        LIMIT 1
                        """,
                        (owner_id, fingerprint, now - 1800.0),
                    ).fetchone()

                if existing:
                    batch_id = str(existing["batch_id"])
                    connection.commit()
                    return self.get_batch(batch_id, owner_id=owner_id, include_results=False), False

                active_items = int(connection.execute(
                    "SELECT COUNT(*) FROM storyboard_batch_items WHERE status IN ('queued', 'running')"
                ).fetchone()[0])
                if active_items + len(compiled_prompts) > self.queue_max_items:
                    raise StoryboardBatchError(
                        429,
                        "IMAGE_QUEUE_FULL",
                        "The storyboard image queue is full.",
                        retry_after_seconds=QUEUE_FULL_RETRY_AFTER_SECONDS,
                    )

                normalized_prefix = str(batch_id_prefix or "").strip()
                if normalized_prefix not in {"sb", "ib"}:
                    raise ValueError("batch_id_prefix must be sb or ib")
                batch_id = f"{normalized_prefix}_{secrets.token_hex(16)}"
                connection.execute(
                    """
                    INSERT INTO storyboard_batches (
                        batch_id, owner_id, idempotency_hash, request_fingerprint, status,
                        requested_model, resolved_model, requested_size, quality, output_format,
                        reference_images_json, base_url, total_count, queued_count,
                        running_count, succeeded_count, failed_count, force_new,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        owner_id,
                        idempotency_hash,
                        fingerprint,
                        payload["model"],
                        resolved_model,
                        payload["size"],
                        payload["quality"],
                        payload["output_format"],
                        json.dumps(payload["image_urls"], ensure_ascii=False),
                        payload["base_url"],
                        len(compiled_prompts),
                        len(compiled_prompts),
                        int(force_new),
                        now,
                        now,
                    ),
                )
                for position, item in enumerate(compiled_prompts):
                    item_fingerprint = _canonical_hash({
                        "batch_fingerprint": fingerprint,
                        "variant_id": item["variant_id"],
                        "prompt": item["prompt_en"],
                        "negative_prompt": item["negative_prompt_en"],
                    })
                    connection.execute(
                        """
                        INSERT INTO storyboard_batch_items (
                            batch_id, position, variant_id, item_fingerprint, prompt,
                            negative_prompt, status, max_attempts, requested_size,
                            queue_entered_at, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id,
                            position,
                            item["variant_id"],
                            item_fingerprint,
                            item["prompt_en"],
                            item["negative_prompt_en"],
                            self.max_attempts,
                            payload["size"],
                            now,
                            now,
                            now,
                        ),
                    )
                connection.commit()
            except Exception:
                connection.rollback()
                raise

        return self.get_batch(batch_id, owner_id=owner_id, include_results=False), True

    def _select_batch_and_items(
        self,
        batch_id: str,
        *,
        owner_id: str,
    ) -> tuple[sqlite3.Row, list[sqlite3.Row]]:
        with closing(self._connect()) as connection:
            batch = connection.execute(
                "SELECT * FROM storyboard_batches WHERE batch_id = ? AND owner_id = ?",
                (batch_id, owner_id),
            ).fetchone()
            if batch is None:
                raise StoryboardBatchError(404, "STORYBOARD_BATCH_NOT_FOUND", "Storyboard batch was not found.")
            items = connection.execute(
                "SELECT * FROM storyboard_batch_items WHERE batch_id = ? ORDER BY position",
                (batch_id,),
            ).fetchall()
        return batch, items

    @staticmethod
    def _gallery_markdown(items: list[sqlite3.Row]) -> str:
        sections: list[str] = []
        for item in items:
            if item["status"] != "succeeded" or not item["permanent_url"]:
                continue
            variant_id = int(item["variant_id"])
            sections.append(
                f"### 候选图 {variant_id}\n\n"
                f"![候选图 {variant_id}]({item['permanent_url']})"
            )
        if not sections:
            return ""
        sections.append("请回复认可的候选图编号，例如：1、4、7。")
        return "\n\n---\n\n".join(sections)

    def get_batch(
        self,
        batch_id: str,
        *,
        owner_id: str,
        include_results: bool = True,
    ) -> dict[str, Any]:
        batch, items = self._select_batch_and_items(batch_id, owner_id=owner_id)
        status = str(batch["status"])
        terminal = status in TERMINAL_BATCH_STATUSES
        counts = {
            "queued": int(batch["queued_count"]),
            "running": int(batch["running_count"]),
            "succeeded": int(batch["succeeded_count"]),
            "failed": int(batch["failed_count"]),
        }
        completed = counts["succeeded"] + counts["failed"]
        total = int(batch["total_count"])
        response: dict[str, Any] = {
            "success": True,
            "batch_id": str(batch["batch_id"]),
            "status": status,
            "terminal": terminal,
            "total": total,
            "counts": counts,
            "progress_percent": int(completed * 100 / total) if total else 100,
            "retry_after_seconds": 0 if terminal else 10,
            "created": int(batch["created_at"]),
            "updated": int(batch["updated_at"]),
        }
        if not include_results:
            return response

        candidates: list[dict[str, Any]] = []
        failed_items: list[dict[str, Any]] = []
        for item in items:
            if item["status"] == "succeeded":
                width = int(item["actual_width"])
                height = int(item["actual_height"])
                candidates.append({
                    "variant_id": int(item["variant_id"]),
                    "success": True,
                    "data": {
                        "image_url": str(item["permanent_url"]),
                        "model": str(batch["requested_model"]),
                        "requested_size": str(item["requested_size"]),
                        "actual_size": f"{width}x{height}",
                        "width": width,
                        "height": height,
                        "created": int(item["completed_at"] or item["updated_at"]),
                    },
                })
            elif item["status"] == "failed":
                failed_items.append({
                    "variant_id": int(item["variant_id"]),
                    "retryable": bool(item["retryable"]),
                    "error": {
                        "code": str(item["error_code"] or "IMAGE_GENERATION_FAILED"),
                        "category": str(item["error_category"] or "upstream"),
                        "message": str(item["error_message"] or "Image generation failed."),
                    },
                })
        response["candidate_images"] = candidates
        response["failed_items"] = failed_items
        response["gallery_markdown"] = self._gallery_markdown(items) if terminal else ""
        return response

    def _get_revision(self, batch_id: str, owner_id: str) -> tuple[int, bool]:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT revision, status FROM storyboard_batches WHERE batch_id = ? AND owner_id = ?",
                (batch_id, owner_id),
            ).fetchone()
        if row is None:
            raise StoryboardBatchError(404, "STORYBOARD_BATCH_NOT_FOUND", "Storyboard batch was not found.")
        return int(row["revision"]), str(row["status"]) in TERMINAL_BATCH_STATUSES

    async def wait_for_batch(
        self,
        batch_id: str,
        *,
        owner_id: str,
        wait_seconds: int,
        include_results: bool,
    ) -> dict[str, Any]:
        wait_for = min(max(0, int(wait_seconds)), self.long_poll_max_seconds)
        revision, terminal = await asyncio.to_thread(self._get_revision, batch_id, owner_id)
        if wait_for <= 0 or terminal:
            return await asyncio.to_thread(
                self.get_batch,
                batch_id,
                owner_id=owner_id,
                include_results=include_results,
            )
        deadline = time.monotonic() + wait_for
        while time.monotonic() < deadline:
            await asyncio.sleep(min(0.25, max(0.01, deadline - time.monotonic())))
            current_revision, terminal = await asyncio.to_thread(self._get_revision, batch_id, owner_id)
            if current_revision != revision or terminal:
                break
        return await asyncio.to_thread(
            self.get_batch,
            batch_id,
            owner_id=owner_id,
            include_results=include_results,
        )

    def retry_failed_items(
        self,
        batch_id: str,
        *,
        owner_id: str,
        variant_ids: list[int] | None,
        retry_request_id: str | None,
    ) -> tuple[dict[str, Any], bool]:
        now = _now()
        requested = sorted(set(variant_ids or []))
        retry_id = str(retry_request_id or "").strip()
        retry_hash = self._idempotency_hash(owner_id, f"{batch_id}\0retry\0{retry_id}") if retry_id else ""
        retry_fingerprint = _canonical_hash(requested)

        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                batch = connection.execute(
                    "SELECT batch_id FROM storyboard_batches WHERE batch_id = ? AND owner_id = ?",
                    (batch_id, owner_id),
                ).fetchone()
                if batch is None:
                    raise StoryboardBatchError(404, "STORYBOARD_BATCH_NOT_FOUND", "Storyboard batch was not found.")
                if retry_hash:
                    prior = connection.execute(
                        "SELECT request_fingerprint FROM storyboard_batch_retries WHERE retry_hash = ?",
                        (retry_hash,),
                    ).fetchone()
                    if prior:
                        if prior["request_fingerprint"] != retry_fingerprint:
                            raise StoryboardBatchError(
                                409,
                                "BATCH_RETRY_IDEMPOTENCY_CONFLICT",
                                "retry_request_id was already used with different variant_ids.",
                            )
                        connection.commit()
                        return self.get_batch(batch_id, owner_id=owner_id), False

                items = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE batch_id = ? ORDER BY position",
                    (batch_id,),
                ).fetchall()
                by_variant = {int(item["variant_id"]): item for item in items}
                if requested:
                    invalid = [
                        variant_id
                        for variant_id in requested
                        if variant_id not in by_variant
                        or by_variant[variant_id]["status"] != "failed"
                        or not bool(by_variant[variant_id]["retryable"])
                        or int(by_variant[variant_id]["attempt"]) >= int(by_variant[variant_id]["max_attempts"])
                    ]
                    if invalid:
                        raise StoryboardBatchError(
                            409,
                            "BATCH_ITEM_NOT_RETRYABLE",
                            "One or more requested variants cannot be retried.",
                        )
                    targets = [by_variant[variant_id] for variant_id in requested]
                else:
                    targets = [
                        item
                        for item in items
                        if item["status"] == "failed"
                        and bool(item["retryable"])
                        and int(item["attempt"]) < int(item["max_attempts"])
                    ]
                if not targets:
                    raise StoryboardBatchError(
                        409,
                        "NO_RETRYABLE_BATCH_ITEMS",
                        "The batch has no retryable failed items.",
                    )

                active_items = int(connection.execute(
                    "SELECT COUNT(*) FROM storyboard_batch_items WHERE status IN ('queued', 'running')"
                ).fetchone()[0])
                if active_items + len(targets) > self.queue_max_items:
                    raise StoryboardBatchError(
                        429,
                        "IMAGE_QUEUE_FULL",
                        "The storyboard image queue is full.",
                        retry_after_seconds=QUEUE_FULL_RETRY_AFTER_SECONDS,
                    )

                for item in targets:
                    connection.execute(
                        """
                        UPDATE storyboard_batch_items
                        SET status = 'queued', next_retry_at = NULL, retryable = 0,
                            error_code = NULL, error_category = NULL, error_message = NULL,
                            queue_entered_at = ?, updated_at = ?, completed_at = NULL
                        WHERE item_id = ?
                        """,
                        (now, now, int(item["item_id"])),
                    )
                if retry_hash:
                    connection.execute(
                        """
                        INSERT INTO storyboard_batch_retries (
                            retry_hash, batch_id, owner_id, request_fingerprint, created_at
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (retry_hash, batch_id, owner_id, retry_fingerprint, now),
                    )
                self._recompute_batch(connection, batch_id, now)
                connection.commit()
            except Exception:
                connection.rollback()
                raise
        return self.get_batch(batch_id, owner_id=owner_id), True

    def _recompute_batch(self, connection: sqlite3.Connection, batch_id: str, now: float) -> None:
        rows = connection.execute(
            "SELECT status, COUNT(*) AS count FROM storyboard_batch_items WHERE batch_id = ? GROUP BY status",
            (batch_id,),
        ).fetchall()
        counts = {str(row["status"]): int(row["count"]) for row in rows}
        queued = counts.get("queued", 0)
        running = counts.get("running", 0)
        succeeded = counts.get("succeeded", 0)
        failed = counts.get("failed", 0) + counts.get("cancelled", 0)
        total = queued + running + succeeded + failed
        current = connection.execute(
            "SELECT status FROM storyboard_batches WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()
        current_status = str(current["status"]) if current else "failed"
        if current_status == "cancelled":
            status = "cancelled"
        elif queued or running:
            status = "queued" if queued == total and not running else "running"
        elif succeeded == total:
            status = "succeeded"
        elif succeeded:
            status = "partial"
        else:
            status = "failed"
        completed_at = now if status in TERMINAL_BATCH_STATUSES else None
        connection.execute(
            """
            UPDATE storyboard_batches
            SET status = ?, total_count = ?, queued_count = ?, running_count = ?,
                succeeded_count = ?, failed_count = ?, updated_at = ?, completed_at = ?,
                revision = revision + 1
            WHERE batch_id = ?
            """,
            (status, total, queued, running, succeeded, failed, now, completed_at, batch_id),
        )

    def _recover_interrupted_items(self) -> None:
        now = _now()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE status = 'running'"
                ).fetchall()
                touched: set[str] = set()
                for item in rows:
                    batch_id = str(item["batch_id"])
                    touched.add(batch_id)
                    if item["temporary_url"] or not bool(item["upstream_submitted"]):
                        connection.execute(
                            """
                            UPDATE storyboard_batch_items
                            SET status = 'queued', next_retry_at = NULL, queue_entered_at = ?, updated_at = ?
                            WHERE item_id = ?
                            """,
                            (now, now, int(item["item_id"])),
                        )
                        continue
                    connection.execute(
                        """
                        UPDATE storyboard_batch_items
                        SET status = 'failed', error_code = 'WORKER_INTERRUPTED_UNCERTAIN',
                            error_category = 'timeout',
                            error_message = 'The worker restarted after upstream submission; the item was not resubmitted.',
                            retryable = 0, completed_at = ?, updated_at = ?
                        WHERE item_id = ?
                        """,
                        (now, now, int(item["item_id"])),
                    )
                    connection.execute(
                        """
                        UPDATE storyboard_batch_attempts
                        SET status = 'interrupted', error_code = 'WORKER_INTERRUPTED_UNCERTAIN',
                            error_category = 'timeout', retryable = 0, completed_at = ?
                        WHERE batch_id = ? AND variant_id = ? AND attempt = ? AND completed_at IS NULL
                        """,
                        (now, batch_id, int(item["variant_id"]), int(item["attempt"])),
                    )
                for batch_id in touched:
                    self._recompute_batch(connection, batch_id, now)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    async def start(self) -> None:
        if self._workers:
            return
        await asyncio.to_thread(self._recover_interrupted_items)
        self._wake_event = asyncio.Event()
        self._reference_lock = asyncio.Lock()
        self._workers = [
            asyncio.create_task(self._worker(index), name=f"storyboard-image-worker-{index}")
            for index in range(self.worker_count)
        ]
        self._wake_event.set()

    async def stop(self) -> None:
        workers, self._workers = self._workers, []
        for worker in workers:
            worker.cancel()
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        for task in self._reference_tasks.values():
            task.cancel()
        self._reference_tasks.clear()
        self._wake_event = None
        self._reference_lock = None

    async def enqueue(self) -> None:
        if not self._workers:
            await self.start()
        if self._wake_event is not None:
            self._wake_event.set()

    def _claim_next_item(self) -> dict[str, Any] | None:
        now = _now()
        if now < self._queue_paused_until:
            return None
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    """
                    SELECT i.*
                    FROM storyboard_batch_items AS i
                    JOIN storyboard_batches AS b ON b.batch_id = i.batch_id
                    WHERE i.status = 'queued'
                      AND (i.next_retry_at IS NULL OR i.next_retry_at <= ?)
                      AND b.status <> 'cancelled'
                    ORDER BY COALESCE(b.last_dispatched_at, 0) ASC,
                             b.created_at ASC,
                             i.position ASC
                    LIMIT 1
                    """,
                    (now,),
                ).fetchone()
                if row is None:
                    connection.commit()
                    return None
                updated = connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET status = 'running', started_at = COALESCE(started_at, ?),
                        next_retry_at = NULL, updated_at = ?
                    WHERE item_id = ? AND status = 'queued'
                    """,
                    (now, now, int(row["item_id"])),
                )
                if updated.rowcount != 1:
                    connection.rollback()
                    return None
                connection.execute(
                    "UPDATE storyboard_batches SET last_dispatched_at = ? WHERE batch_id = ?",
                    (now, str(row["batch_id"])),
                )
                self._recompute_batch(connection, str(row["batch_id"]), now)
                claimed = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE item_id = ?",
                    (int(row["item_id"]),),
                ).fetchone()
                connection.commit()
                return dict(claimed) if claimed else None
            except Exception:
                connection.rollback()
                raise

    async def _worker(self, worker_index: int) -> None:
        while True:
            assert self._wake_event is not None
            self._wake_event.clear()
            item = await asyncio.to_thread(self._claim_next_item)
            if item is None:
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=0.5)
                except TimeoutError:
                    pass
                continue
            await self._process_item(item, worker_index)

    def _load_batch_row(self, batch_id: str) -> dict[str, Any]:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM storyboard_batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
        if row is None:
            raise StoryboardBatchError(404, "STORYBOARD_BATCH_NOT_FOUND", "Storyboard batch was not found.")
        return dict(row)

    async def _download_reference_set(self, batch_id: str) -> list[tuple[bytes, str, str]]:
        batch = await asyncio.to_thread(self._load_batch_row, batch_id)
        urls = _decode_json_list(batch["reference_images_json"])
        results = await asyncio.gather(
            *(asyncio.to_thread(self.image_fetcher, url) for url in urls)
        )
        if sum(len(item.data) for item in results) > MAX_TOTAL_REFERENCE_BYTES:
            raise SafeImageFetchError(
                413,
                "IMAGE_TOO_LARGE",
                "Combined reference images exceed the size limit.",
            )
        return [item.as_image_input() for item in results]

    async def _reference_images(self, batch_id: str) -> list[tuple[bytes, str, str]]:
        assert self._reference_lock is not None
        async with self._reference_lock:
            task = self._reference_tasks.get(batch_id)
            if task is None:
                task = asyncio.create_task(
                    self._download_reference_set(batch_id),
                    name=f"storyboard-references-{batch_id}",
                )
                self._reference_tasks[batch_id] = task
        return await asyncio.shield(task)

    def _begin_generation_attempt(self, item_id: int) -> dict[str, Any]:
        now = _now()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                item = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE item_id = ? AND status = 'running'",
                    (item_id,),
                ).fetchone()
                if item is None:
                    raise StoryboardBatchError(409, "BATCH_ITEM_STATE_CHANGED", "Storyboard item state changed.")
                attempt = int(item["attempt"]) + 1
                if attempt > int(item["max_attempts"]):
                    raise StoryboardBatchError(409, "BATCH_ITEM_ATTEMPTS_EXHAUSTED", "Storyboard item attempts are exhausted.")
                request_id = "sbi_" + hashlib.sha256(
                    f"{item['batch_id']}\0{item['variant_id']}\0{item['item_fingerprint']}\0{attempt}".encode("utf-8")
                ).hexdigest()[:32]
                connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET attempt = ?, upstream_request_id = ?, upstream_submitted = 0,
                        selected_account_ref = NULL, error_code = NULL,
                        error_category = NULL, error_message = NULL, retryable = 0,
                        updated_at = ?
                    WHERE item_id = ?
                    """,
                    (attempt, request_id, now, item_id),
                )
                connection.execute(
                    """
                    INSERT INTO storyboard_batch_attempts (
                        batch_id, variant_id, attempt, request_id, status, started_at
                    ) VALUES (?, ?, ?, ?, 'running', ?)
                    """,
                    (str(item["batch_id"]), int(item["variant_id"]), attempt, request_id, now),
                )
                updated = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE item_id = ?",
                    (item_id,),
                ).fetchone()
                connection.commit()
                return dict(updated)
            except Exception:
                connection.rollback()
                raise

    def _mark_upstream_submitted(self, item_id: int) -> None:
        with closing(self._connect()) as connection:
            connection.execute(
                "UPDATE storyboard_batch_items SET upstream_submitted = 1, updated_at = ? WHERE item_id = ?",
                (_now(), item_id),
            )

    def _mark_generated(
        self,
        item: dict[str, Any],
        *,
        temporary_url: str,
        account_ref: str | None,
    ) -> dict[str, Any]:
        now = _now()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET temporary_url = ?, selected_account_ref = ?, updated_at = ?
                    WHERE item_id = ?
                    """,
                    (temporary_url, account_ref, now, int(item["item_id"])),
                )
                connection.execute(
                    """
                    UPDATE storyboard_batch_attempts
                    SET status = 'generated', account_ref = ?, completed_at = ?
                    WHERE batch_id = ? AND variant_id = ? AND attempt = ?
                    """,
                    (
                        account_ref,
                        now,
                        str(item["batch_id"]),
                        int(item["variant_id"]),
                        int(item["attempt"]),
                    ),
                )
                updated = connection.execute(
                    "SELECT * FROM storyboard_batch_items WHERE item_id = ?",
                    (int(item["item_id"]),),
                ).fetchone()
                connection.commit()
                return dict(updated)
            except Exception:
                connection.rollback()
                raise

    def _mark_succeeded(
        self,
        item: dict[str, Any],
        *,
        permanent_url: str,
        width: int,
        height: int,
        mime_type: str,
    ) -> None:
        now = _now()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET status = 'succeeded', permanent_url = ?, actual_width = ?,
                        actual_height = ?, mime_type = ?, error_code = NULL,
                        error_category = NULL, error_message = NULL, retryable = 0,
                        completed_at = ?, updated_at = ?
                    WHERE item_id = ?
                    """,
                    (permanent_url, width, height, mime_type, now, now, int(item["item_id"])),
                )
                self._recompute_batch(connection, str(item["batch_id"]), now)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def _record_failure(
        self,
        item: dict[str, Any],
        *,
        code: str,
        category: str,
        message: str,
        retryable: bool,
        retry_after: float | None = None,
        account_ref: str | None = None,
        stop_batch: bool = False,
    ) -> None:
        now = _now()
        attempt = int(item["attempt"])
        max_attempts = int(item["max_attempts"])
        should_requeue = bool(retryable and attempt < max_attempts and not stop_batch)
        remains_retryable = bool(retryable and attempt < max_attempts and not stop_batch)
        delay = min(
            self.retry_delay_cap_seconds,
            max(0.0, float(retry_after if retry_after is not None else 5.0)),
        )
        excluded = _decode_json_list(item.get("excluded_account_refs_json"))
        if account_ref and account_ref not in excluded:
            excluded.append(account_ref)

        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                status = "queued" if should_requeue else "failed"
                connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET status = ?, selected_account_ref = COALESCE(?, selected_account_ref),
                        excluded_account_refs_json = ?, next_retry_at = ?,
                        error_code = ?, error_category = ?, error_message = ?,
                        retryable = ?, queue_entered_at = CASE WHEN ? = 'queued' THEN ? ELSE queue_entered_at END,
                        completed_at = CASE WHEN ? = 'failed' THEN ? ELSE NULL END,
                        updated_at = ?
                    WHERE item_id = ?
                    """,
                    (
                        status,
                        account_ref,
                        json.dumps(excluded),
                        now + delay if should_requeue else None,
                        code,
                        category,
                        message,
                        int(remains_retryable),
                        status,
                        now,
                        status,
                        now,
                        now,
                        int(item["item_id"]),
                    ),
                )
                connection.execute(
                    """
                    UPDATE storyboard_batch_attempts
                    SET status = 'failed', account_ref = ?, error_code = ?,
                        error_category = ?, retryable = ?, completed_at = ?
                    WHERE batch_id = ? AND variant_id = ? AND attempt = ?
                    """,
                    (
                        account_ref,
                        code,
                        category,
                        int(remains_retryable),
                        now,
                        str(item["batch_id"]),
                        int(item["variant_id"]),
                        attempt,
                    ),
                )
                if stop_batch:
                    connection.execute(
                        """
                        UPDATE storyboard_batch_items
                        SET status = 'failed', error_code = ?, error_category = ?,
                            error_message = ?, retryable = 0, completed_at = ?, updated_at = ?
                        WHERE batch_id = ? AND status = 'queued'
                        """,
                        (code, category, message, now, now, str(item["batch_id"])),
                    )
                self._recompute_batch(connection, str(item["batch_id"]), now)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def _record_storage_failure(
        self,
        item: dict[str, Any],
        *,
        code: str,
        message: str,
    ) -> None:
        now = _now()
        storage_attempt = int(item.get("storage_attempt") or 0) + 1
        should_requeue = storage_attempt < self.max_attempts
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    """
                    UPDATE storyboard_batch_items
                    SET status = ?, storage_attempt = ?, next_retry_at = ?,
                        error_code = ?, error_category = 'storage', error_message = ?,
                        retryable = 1, queue_entered_at = CASE WHEN ? THEN ? ELSE queue_entered_at END,
                        completed_at = CASE WHEN ? THEN NULL ELSE ? END, updated_at = ?
                    WHERE item_id = ?
                    """,
                    (
                        "queued" if should_requeue else "failed",
                        storage_attempt,
                        now + min(self.retry_delay_cap_seconds, 5.0) if should_requeue else None,
                        code,
                        message,
                        int(should_requeue),
                        now,
                        int(should_requeue),
                        now,
                        now,
                        int(item["item_id"]),
                    ),
                )
                self._recompute_batch(connection, str(item["batch_id"]), now)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    async def _store_generated_output(
        self,
        item: dict[str, Any],
        batch: dict[str, Any],
    ) -> dict[str, int]:
        metrics = {"media_download_ms": 0, "storage_ms": 0}
        try:
            download_started = time.monotonic()
            try:
                output = await asyncio.to_thread(self.image_fetcher, str(item["temporary_url"]))
            finally:
                metrics["media_download_ms"] = int((time.monotonic() - download_started) * 1000)
            width, height = await asyncio.to_thread(_image_dimensions, output.data)
            storage_started = time.monotonic()
            try:
                stored = await asyncio.to_thread(
                    self.image_storage.save,
                    output.data,
                    str(batch["base_url"]),
                    output_format=str(batch["output_format"]),
                    random_name=True,
                    permanent=True,
                )
            finally:
                metrics["storage_ms"] = int((time.monotonic() - storage_started) * 1000)
            if not stored.url.startswith("https://"):
                raise ImageStorageError("public image URL is not HTTPS")
            mime_type = {
                "png": "image/png",
                "jpeg": "image/jpeg",
                "webp": "image/webp",
            }.get(str(batch["output_format"]), output.mime_type)
            await asyncio.to_thread(
                self._mark_succeeded,
                item,
                permanent_url=stored.url,
                width=width,
                height=height,
                mime_type=mime_type,
            )
        except StoryboardBatchError as exc:
            await asyncio.to_thread(
                self._record_storage_failure,
                item,
                code=exc.code,
                message=exc.message,
            )
        except SafeImageFetchError:
            await asyncio.to_thread(
                self._record_storage_failure,
                item,
                code="OUTPUT_STORAGE_DOWNLOAD_FAILED",
                message="Generated image could not be downloaded for permanent storage.",
            )
        except ImageStorageError:
            await asyncio.to_thread(
                self._record_storage_failure,
                item,
                code="OUTPUT_STORAGE_FAILED",
                message="Generated image could not be stored permanently.",
            )
        except Exception:
            await asyncio.to_thread(
                self._record_storage_failure,
                item,
                code="OUTPUT_STORAGE_FAILED",
                message="Generated image could not be stored permanently.",
            )
        return metrics

    async def _process_item(self, item: dict[str, Any], worker_index: int) -> None:
        batch_id = str(item["batch_id"])
        batch = await asyncio.to_thread(self._load_batch_row, batch_id)
        started = time.monotonic()
        timings = {
            "queue_wait_ms": max(
                0,
                int((float(item["updated_at"]) - float(item["queue_entered_at"])) * 1000),
            ),
            "reference_download_ms": 0,
            "account_select_ms": 0,
            "upstream_generation_ms": 0,
            "upstream_slot_wait_ms": 0,
            "upstream_upload_images_ms": 0,
            "media_download_ms": 0,
            "storage_ms": 0,
        }
        try:
            if item.get("temporary_url"):
                timings.update(await self._store_generated_output(item, batch))
                return

            item = await asyncio.to_thread(self._begin_generation_attempt, int(item["item_id"]))
            prompt = _combine_prompt(str(item["prompt"]), str(item["negative_prompt"]))
            await asyncio.to_thread(self.content_checker, prompt)
            references_started = time.monotonic()
            try:
                references = await self._reference_images(batch_id)
            finally:
                timings["reference_download_ms"] = int(
                    (time.monotonic() - references_started) * 1000
                )
            excluded_refs = _decode_json_list(item.get("excluded_account_refs_json"))
            await asyncio.to_thread(self._mark_upstream_submitted, int(item["item_id"]))
            generation_started = time.monotonic()
            try:
                generated = await asyncio.to_thread(
                    self.flow_client.generate_image,
                    legacy_model=str(batch["requested_model"]),
                    prompt=prompt,
                    images=references,
                    request_id=str(item["upstream_request_id"]),
                    exclude_account_refs=excluded_refs,
                )
            finally:
                timings["upstream_generation_ms"] = int(
                    (time.monotonic() - generation_started) * 1000
                )
            upstream_performance = generated.performance or {}
            timings["account_select_ms"] = int(upstream_performance.get("token_select_ms") or 0)
            image_performance = upstream_performance.get("image_generation")
            if isinstance(image_performance, dict):
                timings["upstream_slot_wait_ms"] = int(image_performance.get("slot_wait_ms") or 0)
                timings["upstream_upload_images_ms"] = int(image_performance.get("upload_images_ms") or 0)
            item = await asyncio.to_thread(
                self._mark_generated,
                item,
                temporary_url=generated.url,
                account_ref=generated.account_ref,
            )
            timings.update(await self._store_generated_output(item, batch))
        except Flow2APIError as exc:
            retry_after = exc.retry_after
            if exc.status_code == 503 or exc.category == "availability":
                pause_seconds = max(5.0, min(float(retry_after or 30.0), 300.0))
                self._queue_paused_until = max(
                    self._queue_paused_until,
                    _now() + pause_seconds,
                )
                retry_after = pause_seconds
            await asyncio.to_thread(
                self._record_failure,
                item,
                code=exc.code,
                category=exc.category,
                message=exc.message,
                retryable=exc.retryable,
                retry_after=retry_after,
                account_ref=exc.account_ref,
                stop_batch=exc.category == "auth",
            )
        except SafeImageFetchError as exc:
            await asyncio.to_thread(
                self._record_failure,
                item,
                code=exc.code,
                category="validation" if exc.status_code < 500 else "network",
                message=f"Reference image download failed: {exc.message}",
                retryable=False,
            )
        except HTTPException as exc:
            detail = exc.detail if isinstance(exc.detail, dict) else {}
            await asyncio.to_thread(
                self._record_failure,
                item,
                code="CONTENT_REJECTED" if exc.status_code < 500 else "CONTENT_REVIEW_FAILED",
                category="content_policy" if exc.status_code < 500 else "upstream",
                message=str(detail.get("error") or "Request content was rejected."),
                retryable=False,
            )
        except StoryboardBatchError as exc:
            await asyncio.to_thread(
                self._record_failure,
                item,
                code=exc.code,
                category="validation" if exc.status_code < 500 else "upstream",
                message=exc.message,
                retryable=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.to_thread(
                self._record_failure,
                item,
                code="IMAGE_BATCH_ITEM_FAILED",
                category="upstream",
                message="Image generation failed.",
                retryable=False,
            )
        finally:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            current_item: dict[str, Any] = item
            try:
                with closing(self._connect()) as connection:
                    row = connection.execute(
                        "SELECT * FROM storyboard_batch_items WHERE item_id = ?",
                        (int(item["item_id"]),),
                    ).fetchone()
                if row is not None:
                    current_item = dict(row)
            except Exception:
                pass
            log_record = {
                "event": "storyboard_item_processed",
                "batch_id": batch_id,
                "variant_id": int(current_item["variant_id"]),
                "attempt": int(current_item.get("attempt") or 0),
                "safe_request_id": current_item.get("upstream_request_id"),
                "status": str(current_item.get("status") or "unknown"),
                "worker": worker_index,
                **timings,
                "total_ms": elapsed_ms,
                "error_code": current_item.get("error_code"),
                "error_category": current_item.get("error_category"),
                "retryable": bool(current_item.get("retryable")),
            }
            print(json.dumps(log_record, ensure_ascii=True))
            try:
                current = await asyncio.to_thread(self._load_batch_row, batch_id)
                if str(current["status"]) in TERMINAL_BATCH_STATUSES:
                    self._reference_tasks.pop(batch_id, None)
            except Exception:
                pass
            if self._wake_event is not None:
                self._wake_event.set()

    def health_metrics(self) -> dict[str, int]:
        cutoff = _now() - 3600.0
        with closing(self._connect()) as connection:
            queue_depth = int(connection.execute(
                "SELECT COUNT(*) FROM storyboard_batch_items WHERE status = 'queued'"
            ).fetchone()[0])
            inflight = int(connection.execute(
                "SELECT COUNT(*) FROM storyboard_batch_items WHERE status = 'running'"
            ).fetchone()[0])
            running_batches = int(connection.execute(
                "SELECT COUNT(*) FROM storyboard_batches WHERE status IN ('queued', 'running')"
            ).fetchone()[0])
            failed_1h = int(connection.execute(
                "SELECT COUNT(*) FROM storyboard_batch_items WHERE status = 'failed' AND completed_at >= ?",
                (cutoff,),
            ).fetchone()[0])
            captcha_1h = int(connection.execute(
                "SELECT COUNT(*) FROM storyboard_batch_attempts WHERE error_category = 'captcha' AND completed_at >= ?",
                (cutoff,),
            ).fetchone()[0])
        return {
            "image_workers": self.worker_count,
            "image_inflight": inflight,
            "image_queue_depth": queue_depth,
            "storyboard_batches_running": running_batches,
            "storyboard_items_failed_1h": failed_1h,
            "recaptcha_failures_1h": captcha_1h,
        }


storyboard_batch_service = StoryboardBatchService()
