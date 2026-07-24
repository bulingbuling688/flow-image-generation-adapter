from __future__ import annotations

from contextlib import asynccontextmanager
import asyncio
import hashlib
import os
from pathlib import Path
import secrets
from urllib.parse import urlparse

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr

from services.batch_service import StoryboardBatchError, storyboard_batch_service
from services.settings import IMAGE_DIR, required_env


MAX_BODY_BYTES = 512 * 1024
DEFAULT_BATCH_SIZE = 20


class ImageBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    prompt: StrictStr
    count: StrictInt | None = None
    reference_image_urls: list[StrictStr] = Field(default_factory=list)


def _authenticate(authorization: str | None) -> str:
    scheme, _, token = str(authorization or "").partition(" ")
    expected = required_env("ADAPTER_API_KEY")
    if scheme.lower() != "bearer" or not token or not secrets.compare_digest(token, expected):
        raise HTTPException(status_code=401, detail={"code": "UNAUTHORIZED", "message": "Invalid bearer token."})
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _batch_size() -> int:
    try:
        value = int(os.getenv("COZE_IMAGE_BATCH_SIZE") or DEFAULT_BATCH_SIZE)
    except ValueError:
        return DEFAULT_BATCH_SIZE
    return value if 1 <= value <= 20 else DEFAULT_BATCH_SIZE


def _validate(body: ImageBatchRequest, request: Request) -> tuple[str, int, list[str]]:
    content_length = str(request.headers.get("content-length") or "").strip()
    if content_length.isdigit() and int(content_length) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail={"code": "BATCH_REQUEST_TOO_LARGE", "message": "Request exceeds 512 KiB."})
    prompt = body.prompt.strip()
    if not prompt:
        raise HTTPException(status_code=400, detail={"code": "INVALID_PROMPT", "message": "prompt must not be empty."})
    count = body.count if body.count is not None else _batch_size()
    if not 1 <= count <= 20:
        raise HTTPException(status_code=400, detail={"code": "INVALID_BATCH_SIZE", "message": "count must be between 1 and 20."})
    if len(body.reference_image_urls) > 3:
        raise HTTPException(status_code=400, detail={"code": "INVALID_IMAGE_COUNT", "message": "At most 3 reference images are allowed."})
    references: list[str] = []
    for raw in body.reference_image_urls:
        value = raw.strip()
        try:
            parsed = urlparse(value)
        except ValueError:
            parsed = None
        if not parsed or parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise HTTPException(status_code=400, detail={"code": "INVALID_IMAGE_URL", "message": "Reference images must use public HTTPS URLs."})
        references.append(value)
    return prompt, count, references


def _create_response(response: dict) -> dict:
    return {
        "success": bool(response.get("success", True)),
        "batch_id": str(response["batch_id"]),
        "status": str(response["status"]),
        "terminal": bool(response["terminal"]),
        "total": int(response["total"]),
        "progress_percent": int(response["progress_percent"]),
        "retry_after_seconds": int(response["retry_after_seconds"]),
    }


def _query_response(response: dict) -> dict:
    counts = response.get("counts") if isinstance(response.get("counts"), dict) else {}
    candidates = response.get("candidate_images") if isinstance(response.get("candidate_images"), list) else []
    ordered = sorted(candidates, key=lambda item: int(item.get("variant_id") or 0))
    images = []
    for candidate in ordered:
        data = candidate.get("data") if isinstance(candidate.get("data"), dict) else {}
        images.append({
            "index": int(candidate.get("variant_id") or 0),
            "image_url": str(data.get("image_url") or ""),
            "width": int(data.get("width") or 0),
            "height": int(data.get("height") or 0),
        })
    result = {
        "success": bool(response.get("success", True)),
        "batch_id": str(response["batch_id"]),
        "status": str(response["status"]),
        "terminal": bool(response["terminal"]),
        "total": int(response["total"]),
        "completed": int(counts.get("succeeded") or 0) + int(counts.get("failed") or 0),
        "progress_percent": int(response["progress_percent"]),
        "retry_after_seconds": int(response["retry_after_seconds"]),
    }
    if result["terminal"]:
        result["image_urls"] = [item["image_url"] for item in images]
        result["images"] = images
        result["gallery_markdown"] = str(response.get("gallery_markdown") or "")
        result["failed_items"] = response.get("failed_items") or []
    return result


def _batch_error(exc: StoryboardBatchError) -> JSONResponse:
    payload = {"success": False, "error": {"code": exc.code, "message": exc.message}}
    headers = {"Retry-After": str(exc.retry_after_seconds)} if exc.retry_after_seconds else None
    return JSONResponse(status_code=exc.status_code, content=payload, headers=headers)


@asynccontextmanager
async def lifespan(_: FastAPI):
    required_env("ADAPTER_API_KEY")
    required_env("FLOW2API_API_KEY")
    await storyboard_batch_service.start()
    try:
        yield
    finally:
        await storyboard_batch_service.stop()


app = FastAPI(title="Flow Image Generation Adapter", version="1.0.0", lifespan=lifespan)


@app.get("/health", include_in_schema=False)
async def health():
    return {"status": "ok", "service": "flow-image-generation-adapter", **storyboard_batch_service.health_metrics()}


@app.get("/coze-openapi-v3.json", include_in_schema=False)
async def coze_openapi():
    return FileResponse(Path(__file__).with_name("coze-openapi-v3.json"), media_type="application/json")


@app.post("/v1/coze/image-batches", operation_id="create_image_batch")
async def create_image_batch(body: ImageBatchRequest, request: Request, authorization: str | None = Header(default=None)):
    owner_id = _authenticate(authorization)
    prompt, count, references = _validate(body, request)
    payload = {
        "compiled_prompts": [
            {"variant_id": index, "prompt_en": prompt, "negative_prompt_en": ""}
            for index in range(1, count + 1)
        ],
        "image_urls": references,
        "model": "gpt-image-2",
        "size": "1536x1024",
        "quality": "high",
        "output_format": "png",
        "batch_request_id": None,
        "force_new": False,
        "base_url": f"{request.url.scheme}://{request.headers.get('host', request.url.netloc)}",
    }
    try:
        response, created = await asyncio.to_thread(
            storyboard_batch_service.create_batch,
            owner_id=owner_id,
            payload=payload,
            batch_id_prefix="ib",
        )
        if created:
            await storyboard_batch_service.enqueue()
        return JSONResponse(status_code=202, content=_create_response(response))
    except StoryboardBatchError as exc:
        return _batch_error(exc)


@app.get("/v1/coze/image-batches/{batch_id}", operation_id="get_image_batch")
async def get_image_batch(
    batch_id: str,
    wait_seconds: int = Query(default=0, ge=0, le=50),
    authorization: str | None = Header(default=None),
):
    owner_id = _authenticate(authorization)
    try:
        response = await storyboard_batch_service.wait_for_batch(
            batch_id,
            owner_id=owner_id,
            wait_seconds=wait_seconds,
            include_results=True,
        )
        return _query_response(response)
    except StoryboardBatchError as exc:
        return _batch_error(exc)


@app.api_route("/images/{image_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
async def image_file(image_path: str):
    root = IMAGE_DIR.resolve()
    path = (root / image_path).resolve()
    try:
        path.relative_to(root)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="image not found") from exc
    if not path.is_file() or path.suffix.lower() not in {".png", ".jpg", ".jpeg", ".webp"}:
        raise HTTPException(status_code=404, detail="image not found")
    return FileResponse(path, headers={"Cache-Control": "public, max-age=31536000, immutable"})
