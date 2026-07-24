from __future__ import annotations

import json
import os

from fastapi.testclient import TestClient

import app as app_module


os.environ.setdefault("ADAPTER_API_KEY", "test-adapter-key")
os.environ.setdefault("FLOW2API_API_KEY", "test-flow-key")

AUTH = {"Authorization": "Bearer test-adapter-key"}


class FakeBatchService:
    def __init__(self) -> None:
        self.create_calls: list[dict] = []
        self.wait_calls: list[dict] = []
        self.enqueue_calls = 0

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    def health_metrics(self) -> dict[str, int]:
        return {"image_workers": 2, "image_inflight": 0, "image_queue_depth": 0}

    def create_batch(self, *, owner_id: str, payload: dict, batch_id_prefix: str):
        self.create_calls.append({"owner_id": owner_id, "payload": payload, "batch_id_prefix": batch_id_prefix})
        return {
            "success": True,
            "batch_id": "ib_test",
            "status": "queued",
            "terminal": False,
            "total": len(payload["compiled_prompts"]),
            "progress_percent": 0,
            "retry_after_seconds": 10,
        }, True

    async def enqueue(self) -> None:
        self.enqueue_calls += 1

    async def wait_for_batch(self, batch_id: str, *, owner_id: str, wait_seconds: int, include_results: bool):
        self.wait_calls.append({
            "batch_id": batch_id,
            "owner_id": owner_id,
            "wait_seconds": wait_seconds,
            "include_results": include_results,
        })
        return {
            "success": True,
            "batch_id": batch_id,
            "status": "succeeded",
            "terminal": True,
            "total": 2,
            "counts": {"queued": 0, "running": 0, "succeeded": 2, "failed": 0},
            "progress_percent": 100,
            "retry_after_seconds": 0,
            "candidate_images": [
                {"variant_id": 2, "data": {"image_url": "https://cdn.example/2.png", "width": 1376, "height": 768}},
                {"variant_id": 1, "data": {"image_url": "https://cdn.example/1.png", "width": 1376, "height": 768}},
            ],
            "failed_items": [],
            "gallery_markdown": "![candidate 1](https://cdn.example/1.png)",
        }


def client_with_fake(monkeypatch):
    fake = FakeBatchService()
    monkeypatch.setattr(app_module, "storyboard_batch_service", fake)
    return TestClient(app_module.app), fake


def test_health(monkeypatch):
    client, _ = client_with_fake(monkeypatch)
    with client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["service"] == "flow-image-generation-adapter"


def test_authentication_required(monkeypatch):
    client, _ = client_with_fake(monkeypatch)
    with client:
        response = client.post("/v1/coze/image-batches", json={"prompt": "test"})
    assert response.status_code == 401


def test_empty_prompt_rejected(monkeypatch):
    client, _ = client_with_fake(monkeypatch)
    with client:
        response = client.post("/v1/coze/image-batches", headers=AUTH, json={"prompt": "  "})
    assert response.status_code == 400
    assert response.json()["detail"]["code"] == "INVALID_PROMPT"


def test_count_and_reference_validation(monkeypatch):
    client, _ = client_with_fake(monkeypatch)
    with client:
        invalid_count = client.post("/v1/coze/image-batches", headers=AUTH, json={"prompt": "test", "count": 21})
        invalid_reference = client.post(
            "/v1/coze/image-batches",
            headers=AUTH,
            json={"prompt": "test", "reference_image_urls": ["http://example.com/image.png"]},
        )
    assert invalid_count.status_code == 400
    assert invalid_reference.status_code == 400


def test_prompt_expands_to_requested_count(monkeypatch):
    client, fake = client_with_fake(monkeypatch)
    with client:
        response = client.post(
            "/v1/coze/image-batches",
            headers=AUTH,
            json={
                "prompt": "A product photo",
                "count": 3,
                "reference_image_urls": ["https://example.com/reference.png"],
            },
        )
    assert response.status_code == 202
    assert response.json()["total"] == 3
    payload = fake.create_calls[0]["payload"]
    assert [item["variant_id"] for item in payload["compiled_prompts"]] == [1, 2, 3]
    assert {item["prompt_en"] for item in payload["compiled_prompts"]} == {"A product photo"}
    assert payload["image_urls"] == ["https://example.com/reference.png"]
    assert fake.create_calls[0]["batch_id_prefix"] == "ib"
    assert fake.enqueue_calls == 1


def test_query_preserves_result_order_and_does_not_create(monkeypatch):
    client, fake = client_with_fake(monkeypatch)
    with client:
        response = client.get("/v1/coze/image-batches/ib_test?wait_seconds=45", headers=AUTH)
    assert response.status_code == 200
    result = response.json()
    assert result["image_urls"] == ["https://cdn.example/1.png", "https://cdn.example/2.png"]
    assert [item["index"] for item in result["images"]] == [1, 2]
    assert fake.create_calls == []
    assert fake.wait_calls[0]["wait_seconds"] == 45


def test_openapi_contract(monkeypatch):
    client, _ = client_with_fake(monkeypatch)
    with client:
        response = client.get("/coze-openapi-v3.json")
    document = response.json()
    assert document["servers"][0]["url"] == "https://flow-image-generation-adapter.chatapi.fun"
    assert document["paths"]["/v1/coze/image-batches"]["post"]["operationId"] == "create_image_batch"
    assert document["paths"]["/v1/coze/image-batches/{batch_id}"]["get"]["operationId"] == "get_image_batch"
    properties = document["paths"]["/v1/coze/image-batches"]["post"]["requestBody"]["content"]["application/json"]["schema"]["properties"]
    assert set(properties) == {"prompt", "count", "reference_image_urls"}
    assert properties["count"]["maximum"] == 20
    assert properties["reference_image_urls"]["maxItems"] == 3


def test_openapi_is_valid_json():
    with open("coze-openapi-v3.json", encoding="utf-8") as handle:
        document = json.load(handle)
    assert document["openapi"] == "3.0.3"
