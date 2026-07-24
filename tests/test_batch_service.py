from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
from io import BytesIO
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
import unittest

from PIL import Image

from services.flow2api import Flow2APIError, FlowGeneratedImage
from services.image_storage import ImageStorageError, StoredImage
from services.safe_image_fetcher import DownloadedImage
from services.batch_service import StoryboardBatchError, StoryboardBatchService


ACCOUNT_A = "acct_aaaaaaaaaaaaaaaaaaaaaaaa"
ACCOUNT_B = "acct_bbbbbbbbbbbbbbbbbbbbbbbb"


def image_bytes(size: tuple[int, int] = (1376, 768), color: str = "red") -> bytes:
    output = BytesIO()
    Image.new("RGB", size, color=color).save(output, format="PNG")
    return output.getvalue()


class FakeFetcher:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.payloads = {
            "one": image_bytes((20, 10), "red"),
            "two": image_bytes((20, 10), "green"),
            "three": image_bytes((20, 10), "blue"),
        }
        self.generated = image_bytes()

    def __call__(self, url: str) -> DownloadedImage:
        self.calls.append(url)
        key = url.rsplit("/", 1)[-1].split(".", 1)[0]
        data = self.payloads.get(key, self.generated)
        return DownloadedImage(data=data, filename=f"{key}.png", mime_type="image/png")


class FakeStorage:
    def __init__(self, *, failures: int = 0) -> None:
        self.failures = failures
        self.calls = 0

    def save(self, data: bytes, base_url: str, **_: object) -> StoredImage:
        self.calls += 1
        if self.calls <= self.failures:
            raise ImageStorageError("storage unavailable")
        return StoredImage(
            rel=f"batch/{self.calls}.png",
            url=f"https://cdn.example/batch/{self.calls}.png",
            storage="local",
            size=len(data),
        )


class FakeFlowClient:
    def __init__(self, *, delay: float = 0.0, behavior=None) -> None:
        self.delay = delay
        self.behavior = behavior
        self.calls: list[dict] = []
        self.active = 0
        self.peak = 0
        self._lock = threading.Lock()

    def generate_image(self, **kwargs) -> FlowGeneratedImage:
        with self._lock:
            self.calls.append(kwargs)
            call_number = len(self.calls)
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            if self.delay:
                time.sleep(self.delay)
            if self.behavior is not None:
                result = self.behavior(kwargs, call_number)
                if result is not None:
                    return result
            return FlowGeneratedImage(
                url=f"https://generated.example/{call_number}.png",
                model="gemini-3.1-flash-image-landscape",
                request_id=kwargs.get("request_id"),
                account_ref=ACCOUNT_A if call_number % 2 else ACCOUNT_B,
                performance={
                    "token_select_ms": 7,
                    "image_generation": {
                        "slot_wait_ms": 3,
                        "upload_images_ms": 11,
                    },
                },
            )
        finally:
            with self._lock:
                self.active -= 1


def payload(count: int, *, request_id: str | None = None, force_new: bool = False) -> dict:
    return {
        "compiled_prompts": [
            {
                "variant_id": index,
                "prompt_en": f"prompt-{index}",
                "negative_prompt_en": "watermark",
            }
            for index in range(1, count + 1)
        ],
        "image_urls": [
            "https://refs.example/one.png",
            "https://refs.example/two.png",
            "https://refs.example/three.png",
        ],
        "model": "gpt-image-2",
        "size": "1536x1024",
        "quality": "high",
        "output_format": "png",
        "batch_request_id": request_id,
        "force_new": force_new,
        "base_url": "https://api.example",
    }


class StoryboardBatchServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def service(
        self,
        *,
        flow=None,
        fetcher=None,
        storage=None,
        workers=2,
        max_attempts=3,
        queue_max_items=200,
    ):
        return StoryboardBatchService(
            db_path=Path(self.temp_dir.name) / f"batch-{time.time_ns()}.sqlite3",
            flow_client=flow or FakeFlowClient(),
            image_storage=storage or FakeStorage(),
            image_fetcher=fetcher or FakeFetcher(),
            content_checker=lambda _prompt: None,
            worker_count=workers,
            max_attempts=max_attempts,
            queue_max_items=queue_max_items,
            retry_delay_cap_seconds=0,
        )

    async def wait_terminal(self, service: StoryboardBatchService, batch_id: str, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = service.get_batch(batch_id, owner_id="owner")
            if result["terminal"]:
                return result
            await asyncio.sleep(0.01)
        self.fail("batch did not reach a terminal state")

    async def test_twenty_items_use_two_workers_and_keep_input_order(self):
        flow = FakeFlowClient(delay=0.1)
        fetcher = FakeFetcher()
        service = self.service(flow=flow, fetcher=fetcher, workers=2)
        await service.start()
        try:
            created, is_new = service.create_batch(owner_id="owner", payload=payload(20))
            self.assertTrue(is_new)
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["counts"], {"queued": 0, "running": 0, "succeeded": 20, "failed": 0})
        self.assertEqual([item["variant_id"] for item in result["candidate_images"]], list(range(1, 21)))
        self.assertEqual(flow.peak, 2)
        self.assertEqual(fetcher.calls.count("https://refs.example/one.png"), 1)
        self.assertEqual(fetcher.calls.count("https://refs.example/two.png"), 1)
        self.assertEqual(fetcher.calls.count("https://refs.example/three.png"), 1)
        expected_reference_data = [
            fetcher.payloads["one"],
            fetcher.payloads["two"],
            fetcher.payloads["three"],
        ]
        for call in flow.calls:
            self.assertEqual([item[0] for item in call["images"]], expected_reference_data)
        self.assertIn("### 候选图 20", result["gallery_markdown"])
        self.assertEqual(result["candidate_images"][0]["data"]["actual_size"], "1376x768")

    async def test_idempotency_window_force_new_and_explicit_conflict(self):
        service = self.service()
        first, created = service.create_batch(owner_id="owner", payload=payload(1))
        duplicate, duplicate_created = service.create_batch(owner_id="owner", payload=payload(1))
        forced, forced_created = service.create_batch(
            owner_id="owner",
            payload=payload(1, force_new=True),
        )
        self.assertTrue(created)
        self.assertFalse(duplicate_created)
        self.assertEqual(first["batch_id"], duplicate["batch_id"])
        self.assertTrue(forced_created)
        self.assertNotEqual(first["batch_id"], forced["batch_id"])

        explicit = payload(1, request_id="business-1")
        service.create_batch(owner_id="owner", payload=explicit)
        changed = payload(1, request_id="business-1")
        changed["compiled_prompts"][0]["prompt_en"] = "different"
        with self.assertRaises(StoryboardBatchError) as raised:
            service.create_batch(owner_id="owner", payload=changed)
        self.assertEqual(raised.exception.code, "BATCH_IDEMPOTENCY_CONFLICT")

    async def test_text_only_batch_supports_ib_prefix_and_unique_request_ids(self):
        flow = FakeFlowClient()
        service = self.service(flow=flow, workers=2)
        request = payload(20)
        request["image_urls"] = []

        await service.start()
        try:
            created, was_created = service.create_batch(
                owner_id="owner",
                payload=request,
                batch_id_prefix="ib",
            )
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertTrue(was_created)
        self.assertTrue(created["batch_id"].startswith("ib_"))
        self.assertEqual(result["counts"]["succeeded"], 20)
        self.assertEqual(len(flow.calls), 20)
        self.assertTrue(all(call["images"] == [] for call in flow.calls))
        request_ids = [call["request_id"] for call in flow.calls]
        self.assertEqual(len(set(request_ids)), 20)

    async def test_batches_and_idempotency_are_isolated_by_owner(self):
        service = self.service()
        request = payload(1, request_id="shared-business-id")

        owner_a, owner_a_created = service.create_batch(owner_id="owner-a", payload=request)
        owner_b, owner_b_created = service.create_batch(owner_id="owner-b", payload=request)

        self.assertTrue(owner_a_created)
        self.assertTrue(owner_b_created)
        self.assertNotEqual(owner_a["batch_id"], owner_b["batch_id"])
        with self.assertRaises(StoryboardBatchError) as get_error:
            service.get_batch(owner_a["batch_id"], owner_id="owner-b")
        self.assertEqual(get_error.exception.code, "STORYBOARD_BATCH_NOT_FOUND")
        with self.assertRaises(StoryboardBatchError) as retry_error:
            service.retry_failed_items(
                owner_a["batch_id"],
                owner_id="owner-b",
                variant_ids=None,
                retry_request_id="cross-owner-retry",
            )
        self.assertEqual(retry_error.exception.code, "STORYBOARD_BATCH_NOT_FOUND")

    async def test_captcha_retry_excludes_failed_account_and_preserves_partial_results(self):
        attempts_by_prompt: dict[str, int] = {}

        def behavior(kwargs, call_number):
            prompt_text = kwargs["prompt"]
            attempts_by_prompt[prompt_text] = attempts_by_prompt.get(prompt_text, 0) + 1
            if "prompt-2" in prompt_text and attempts_by_prompt[prompt_text] == 1:
                raise Flow2APIError(
                    500,
                    "PUBLIC_ERROR_UNUSUAL_ACTIVITY",
                    "Upstream verification rejected the generation request.",
                    category="captcha",
                    retryable=True,
                    retry_after=0,
                    request_id=kwargs["request_id"],
                    account_ref=ACCOUNT_A,
                )
            if "prompt-3" in prompt_text:
                raise Flow2APIError(
                    400,
                    "UPSTREAM_CONTENT_POLICY_REJECTED",
                    "The generation request was rejected by the upstream content policy.",
                    category="content_policy",
                    retryable=False,
                    request_id=kwargs["request_id"],
                    account_ref=ACCOUNT_B,
                )
            return FlowGeneratedImage(
                url=f"https://generated.example/{call_number}.png",
                model="gemini-3.1-flash-image-landscape",
                request_id=kwargs["request_id"],
                account_ref=ACCOUNT_B,
            )

        flow = FakeFlowClient(behavior=behavior)
        service = self.service(flow=flow, workers=2)
        await service.start()
        try:
            created, _ = service.create_batch(owner_id="owner", payload=payload(3))
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertEqual(result["status"], "partial")
        self.assertEqual([item["variant_id"] for item in result["candidate_images"]], [1, 2])
        self.assertEqual([item["variant_id"] for item in result["failed_items"]], [3])
        prompt_two_calls = [call for call in flow.calls if "prompt-2" in call["prompt"]]
        self.assertEqual(len(prompt_two_calls), 2)
        self.assertEqual(prompt_two_calls[0]["exclude_account_refs"], [])
        self.assertEqual(prompt_two_calls[1]["exclude_account_refs"], [ACCOUNT_A])

    async def test_storage_retry_does_not_generate_twice(self):
        flow = FakeFlowClient()
        storage = FakeStorage(failures=1)
        service = self.service(flow=flow, storage=storage, workers=1)
        await service.start()
        try:
            created, _ = service.create_batch(owner_id="owner", payload=payload(1))
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(len(flow.calls), 1)
        self.assertEqual(storage.calls, 2)

    async def test_recovery_requeues_unsubmitted_and_fails_uncertain_submission(self):
        service = self.service()
        created, _ = service.create_batch(owner_id="owner", payload=payload(2))
        batch_id = created["batch_id"]
        with service._connect() as connection:
            connection.execute(
                "UPDATE storyboard_batch_items SET status = 'running', upstream_submitted = 0 WHERE variant_id = 1"
            )
            connection.execute(
                """
                UPDATE storyboard_batch_items
                SET status = 'running', upstream_submitted = 1, attempt = 1,
                    upstream_request_id = 'sbi_uncertain'
                WHERE variant_id = 2
                """
            )
        service._recover_interrupted_items()
        result = service.get_batch(batch_id, owner_id="owner")
        self.assertEqual(result["status"], "running")
        self.assertEqual(result["counts"], {"queued": 1, "running": 0, "succeeded": 0, "failed": 1})
        self.assertEqual(result["failed_items"][0]["error"]["code"], "WORKER_INTERRUPTED_UNCERTAIN")

    async def test_long_poll_returns_after_revision_change(self):
        service = self.service()
        created, _ = service.create_batch(owner_id="owner", payload=payload(1))
        started = time.monotonic()
        waiter = asyncio.create_task(service.wait_for_batch(
            created["batch_id"],
            owner_id="owner",
            wait_seconds=2,
            include_results=True,
        ))
        await asyncio.sleep(0.1)
        service._claim_next_item()
        result = await waiter
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual(result["status"], "running")

    async def test_explicit_retry_keeps_successful_item_untouched(self):
        service = self.service(workers=1)
        created, _ = service.create_batch(owner_id="owner", payload=payload(2))
        batch_id = created["batch_id"]
        now = time.time()
        with service._connect() as connection:
            connection.execute(
                """
                UPDATE storyboard_batch_items
                SET status = 'succeeded', permanent_url = 'https://cdn.example/one.png',
                    actual_width = 1376, actual_height = 768, completed_at = ?, updated_at = ?
                WHERE batch_id = ? AND variant_id = 1
                """,
                (now, now, batch_id),
            )
            connection.execute(
                """
                UPDATE storyboard_batch_items
                SET status = 'failed', attempt = 1, retryable = 1,
                    error_code = 'UPSTREAM_RECAPTCHA_REJECTED', error_category = 'captcha',
                    error_message = 'Verification failed.', completed_at = ?, updated_at = ?
                WHERE batch_id = ? AND variant_id = 2
                """,
                (now, now, batch_id),
            )
            service._recompute_batch(connection, batch_id, now)
        response, changed = service.retry_failed_items(
            batch_id,
            owner_id="owner",
            variant_ids=[2],
            retry_request_id="retry-1",
        )
        self.assertTrue(changed)
        self.assertEqual(response["counts"], {"queued": 1, "running": 0, "succeeded": 1, "failed": 0})
        replay, replay_changed = service.retry_failed_items(
            batch_id,
            owner_id="owner",
            variant_ids=[2],
            retry_request_id="retry-1",
        )
        self.assertFalse(replay_changed)
        self.assertEqual(replay["counts"]["succeeded"], 1)

    async def test_fair_claiming_rotates_between_batches(self):
        service = self.service(workers=1)
        first, _ = service.create_batch(
            owner_id="owner",
            payload=payload(3, request_id="first-batch"),
        )
        second, _ = service.create_batch(
            owner_id="owner",
            payload=payload(1, request_id="second-batch"),
        )

        first_claim = service._claim_next_item()
        second_claim = service._claim_next_item()

        self.assertEqual(first_claim["batch_id"], first["batch_id"])
        self.assertEqual(second_claim["batch_id"], second["batch_id"])

    async def test_queue_limit_rejects_batch_atomically(self):
        service = self.service(queue_max_items=2)

        with self.assertRaises(StoryboardBatchError) as raised:
            service.create_batch(owner_id="owner", payload=payload(3))

        self.assertEqual(raised.exception.status_code, 429)
        self.assertEqual(raised.exception.code, "IMAGE_QUEUE_FULL")
        self.assertEqual(raised.exception.retry_after_seconds, 10)
        with service._connect() as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM storyboard_batches").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM storyboard_batch_items").fetchone()[0], 0)

    async def test_global_queue_pause_prevents_claims_during_account_unavailability(self):
        service = self.service(workers=1)
        service.create_batch(owner_id="owner", payload=payload(1))
        service._queue_paused_until = time.time() + 60

        self.assertIsNone(service._claim_next_item())

        service._queue_paused_until = time.time() - 1
        self.assertIsNotNone(service._claim_next_item())

    async def test_503_failure_pauses_queue_and_keeps_item_queryable(self):
        def unavailable(kwargs, _call_number):
            raise Flow2APIError(
                503,
                "FLOW2API_NO_AVAILABLE_ACCOUNT",
                "Flow2API has no available account.",
                category="availability",
                retryable=True,
                request_id=kwargs["request_id"],
            )

        service = self.service(flow=FakeFlowClient(behavior=unavailable), workers=1)
        created, _ = service.create_batch(owner_id="owner", payload=payload(1))
        item = service._claim_next_item()
        service._reference_lock = asyncio.Lock()
        service._wake_event = asyncio.Event()

        await service._process_item(item, worker_index=0)

        result = service.get_batch(created["batch_id"], owner_id="owner")
        self.assertEqual(result["status"], "queued")
        self.assertEqual(result["counts"]["queued"], 1)
        self.assertGreater(service._queue_paused_until, time.time())
        self.assertIsNone(service._claim_next_item())

    async def test_all_non_retryable_failures_produce_failed_terminal_state(self):
        def reject(kwargs, _call_number):
            raise Flow2APIError(
                400,
                "UPSTREAM_CONTENT_POLICY_REJECTED",
                "The generation request was rejected by the upstream content policy.",
                category="content_policy",
                retryable=False,
                request_id=kwargs["request_id"],
                account_ref=ACCOUNT_A,
            )

        service = self.service(flow=FakeFlowClient(behavior=reject), workers=2)
        await service.start()
        try:
            created, _ = service.create_batch(owner_id="owner", payload=payload(3))
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertEqual(result["status"], "failed")
        self.assertTrue(result["terminal"])
        self.assertEqual(result["candidate_images"], [])
        self.assertEqual([item["variant_id"] for item in result["failed_items"]], [1, 2, 3])
        self.assertEqual(result["gallery_markdown"], "")

    async def test_retryable_flag_turns_false_when_attempts_are_exhausted(self):
        def captcha(kwargs, _call_number):
            raise Flow2APIError(
                500,
                "PUBLIC_ERROR_UNUSUAL_ACTIVITY",
                "Upstream verification rejected the generation request.",
                category="captcha",
                retryable=True,
                retry_after=0,
                request_id=kwargs["request_id"],
                account_ref=ACCOUNT_A,
            )

        flow = FakeFlowClient(behavior=captcha)
        service = self.service(flow=flow, workers=1, max_attempts=2)
        await service.start()
        try:
            created, _ = service.create_batch(owner_id="owner", payload=payload(1))
            await service.enqueue()
            result = await self.wait_terminal(service, created["batch_id"])
        finally:
            await service.stop()

        self.assertEqual(len(flow.calls), 2)
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["failed_items"][0]["retryable"])
        with self.assertRaises(StoryboardBatchError) as raised:
            service.retry_failed_items(
                created["batch_id"],
                owner_id="owner",
                variant_ids=None,
                retry_request_id="retry-after-exhaustion",
            )
        self.assertEqual(raised.exception.code, "NO_RETRYABLE_BATCH_ITEMS")

    async def test_structured_log_contains_timings_without_prompt_or_credentials(self):
        service = self.service(workers=1)
        created, _ = service.create_batch(owner_id="owner", payload=payload(1))
        item = service._claim_next_item()
        self.assertIsNotNone(item)
        service._reference_lock = asyncio.Lock()
        service._wake_event = asyncio.Event()
        output = StringIO()

        with redirect_stdout(output):
            await service._process_item(item, worker_index=0)

        record = json.loads(output.getvalue().strip().splitlines()[-1])
        self.assertEqual(record["event"], "storyboard_item_processed")
        self.assertEqual(record["batch_id"], created["batch_id"])
        self.assertEqual(record["status"], "succeeded")
        self.assertEqual(record["account_select_ms"], 7)
        self.assertEqual(record["upstream_slot_wait_ms"], 3)
        self.assertEqual(record["upstream_upload_images_ms"], 11)
        for field in (
            "queue_wait_ms",
            "reference_download_ms",
            "upstream_generation_ms",
            "media_download_ms",
            "storage_ms",
            "total_ms",
            "error_code",
            "error_category",
            "retryable",
        ):
            self.assertIn(field, record)
        serialized = json.dumps(record).lower()
        self.assertNotIn("prompt-1", serialized)
        self.assertNotIn("authorization", serialized)
        self.assertNotIn("cookie", serialized)


if __name__ == "__main__":
    unittest.main()
