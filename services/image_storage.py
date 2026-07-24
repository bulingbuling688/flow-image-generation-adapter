from __future__ import annotations

from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
import secrets
import time

from PIL import Image

from services.settings import IMAGE_DIR


class ImageStorageError(RuntimeError):
    pass


@dataclass(frozen=True)
class StoredImage:
    rel: str
    url: str
    storage: str
    size: int


class ImageStorageService:
    def __init__(self, root: Path = IMAGE_DIR) -> None:
        self.root = Path(root)

    def save(
        self,
        image_data: bytes,
        base_url: str | None = None,
        *,
        output_format: str | None = None,
        random_name: bool = False,
        minimum_retention_days: int = 0,
        permanent: bool = False,
    ) -> StoredImage:
        del minimum_retention_days, permanent
        normalized = str(output_format or "png").strip().lower()
        formats = {
            "png": ("PNG", ".png"),
            "jpeg": ("JPEG", ".jpg"),
            "webp": ("WEBP", ".webp"),
        }
        if normalized not in formats:
            raise ImageStorageError("unsupported image output format")
        pil_format, extension = formats[normalized]
        try:
            with Image.open(BytesIO(image_data)) as source:
                source.load()
                image = source.copy()
            if pil_format == "JPEG" and image.mode != "RGB":
                image = image.convert("RGB")
            elif pil_format != "JPEG" and image.mode not in {"RGB", "RGBA"}:
                image = image.convert("RGBA" if "A" in image.getbands() else "RGB")
            output = BytesIO()
            image.save(output, format=pil_format, **({"quality": 95} if pil_format != "PNG" else {"optimize": True}))
            payload = output.getvalue()
        except Exception as exc:
            raise ImageStorageError("generated image could not be stored") from exc

        directory = Path(time.strftime("%Y"), time.strftime("%m"), time.strftime("%d"))
        filename = f"{secrets.token_hex(16)}{extension}" if random_name else f"{int(time.time())}{extension}"
        rel = (directory / filename).as_posix()
        destination = (self.root / rel).resolve()
        root = self.root.resolve()
        try:
            destination.relative_to(root)
        except ValueError as exc:
            raise ImageStorageError("invalid image path") from exc
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_suffix(destination.suffix + ".tmp")
        temporary.write_bytes(payload)
        temporary.replace(destination)
        public_base = str(base_url or "").rstrip("/")
        if not public_base:
            raise ImageStorageError("public base URL is required")
        return StoredImage(rel=rel, url=f"{public_base}/images/{rel}", storage="local", size=len(payload))


image_storage_service = ImageStorageService()
