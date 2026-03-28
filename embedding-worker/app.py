import os
import uuid
import httpx
import hashlib
import numpy as np
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List, Optional

app = FastAPI()

class EmbedRequest(BaseModel):
    text: str
    # image_urls: if present AND non-empty → multimodal embed
    # if absent or empty  → text-only embed
    image_urls: Optional[List[str]] = None
    request_id: Optional[str] = str(uuid.uuid4())

def generate_fused_vector(text: str, image_data: List[bytes]) -> List[float]:
    """Simulates Qwen3-VL fused embedding (1024-dim, L2-normalised)"""
    seed_str = text + "".join([hashlib.md5(img).hexdigest() for img in image_data])
    seed = int(hashlib.md5(seed_str.encode()).hexdigest(), 16) % (2**32)
    rng = np.random.default_rng(seed)
    vector = rng.standard_normal(1024).astype(np.float32)
    magnitude = np.linalg.norm(vector)
    return (vector / magnitude).tolist()

# ─── Unified /embed endpoint ────────────────────────────────────────────────
# Single endpoint auto-detects text-only vs multimodal based on image_urls:
#   • image_urls absent or []  →  text-only path
#   • image_urls non-empty     →  download images → fused multimodal embed
@app.post("/embed")
async def embed(request: EmbedRequest):
    """
    Unified embedding endpoint.
    - text only:      { "text": "..." }
    - multimodal:     { "text": "...", "image_urls": ["https://..."] }

    The presence of image_urls decides which model path runs.
    This matches the posts_job.py media_ids-based routing.
    """
    if not request.text:
        raise HTTPException(status_code=400, detail="'text' field is required.")

    downloaded_bytes: List[bytes] = []
    temp_files: List[str] = []

    try:
        has_images = bool(request.image_urls and len(request.image_urls) > 0)

        if has_images:
            async with httpx.AsyncClient() as client:
                for url in request.image_urls:
                    try:
                        resp = await client.get(url, timeout=10.0)
                        if resp.status_code == 200:
                            img_bytes = resp.content
                            downloaded_bytes.append(img_bytes)
                            # Temp file write (simulates VL model input path)
                            temp_path = f"/tmp/{uuid.uuid4()}.jpg"
                            with open(temp_path, "wb") as f:
                                f.write(img_bytes)
                            temp_files.append(temp_path)
                    except Exception as e:
                        # Individual image download failure — log and continue with others
                        import logging
                        logging.warning(f"Image download skipped ({url}): {e}")

        # Generate fused vector (image_data=[] for text-only)
        vector = generate_fused_vector(request.text, downloaded_bytes)

        return {
            "request_id": request.request_id,
            "vector": vector,
            "dimensions": 1024,
            "normalised": True,
            "mode": "multimodal" if downloaded_bytes else "text_only"
        }

    finally:
        for f_path in temp_files:
            if os.path.exists(f_path):
                os.remove(f_path)

# ─── Legacy /embed_multimodal kept for backward compat ──────────────────────
@app.post("/embed_multimodal")
async def embed_multimodal(request: EmbedRequest):
    """Legacy endpoint — delegates to unified /embed."""
    return await embed(request)

# ─── Health check ────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "healthy"}