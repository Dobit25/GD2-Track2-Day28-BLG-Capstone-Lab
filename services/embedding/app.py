"""Lightweight OpenAI-compatible 384-dim embedding server (CPU-only SentenceTransformer)."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from pydantic import BaseModel
from sentence_transformers import SentenceTransformer

MODEL_PATH = os.getenv("EMBED_MODEL_PATH", "/models/paraphrase-multilingual-MiniLM-L12-v2")
SERVED_MODEL_NAME = os.getenv("SERVED_MODEL_NAME", "embed")

_model: SentenceTransformer | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global _model
    _model = SentenceTransformer(MODEL_PATH, device="cpu", local_files_only=True)
    yield


app = FastAPI(title="vin-day28-embedding", lifespan=lifespan)


class EmbeddingRequest(BaseModel):
    input: str | list[str]
    model: str = SERVED_MODEL_NAME


@app.get("/health")
def health() -> dict[str, str]:
    dim = _model.get_sentence_embedding_dimension() if _model is not None else 0
    return {"status": "ok", "model": SERVED_MODEL_NAME, "dimensions": str(dim)}


@app.get("/v1/models")
def list_models() -> dict[str, Any]:
    return {
        "object": "list",
        "data": [{"id": SERVED_MODEL_NAME, "object": "model", "owned_by": "vin-day28"}],
    }


@app.post("/v1/embeddings")
def create_embeddings(req: EmbeddingRequest) -> dict[str, Any]:
    assert _model is not None, "Embedding model not loaded"
    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    vectors = _model.encode(texts, normalize_embeddings=True, show_progress_bar=False)
    data = [
        {"object": "embedding", "index": idx, "embedding": vec.tolist()}
        for idx, vec in enumerate(vectors)
    ]
    total_tokens = sum(max(1, len(t.split())) for t in texts)
    return {
        "object": "list",
        "data": data,
        "model": SERVED_MODEL_NAME,
        "usage": {"prompt_tokens": total_tokens, "total_tokens": total_tokens},
    }

