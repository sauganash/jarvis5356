"""Local text embeddings (bge-small-en-v1.5 via fastembed / ONNX Runtime).

Embeddings are computed on this machine, so memory text is not sent to a third party for
this step. The model (~70 MB) downloads once from Hugging Face into ``embed_cache_dir``.
"""

from __future__ import annotations

import threading
from functools import lru_cache
from typing import Any

from jarvis.config import get_settings
from jarvis.db import EMBED_DIM

_BATCH = 64


class Embedder:
    def __init__(self, model_name: str, cache_dir: str) -> None:
        self._model_name = model_name
        self._cache_dir = cache_dir
        self._model: Any = None
        self._lock = threading.Lock()

    def _load(self) -> Any:
        with self._lock:
            if self._model is None:
                from fastembed import TextEmbedding

                self._model = TextEmbedding(model_name=self._model_name, cache_dir=self._cache_dir)
            return self._model

    def passages(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        out = [v.tolist() for v in self._load().passage_embed(texts, batch_size=_BATCH)]
        if any(len(v) != EMBED_DIM for v in out):
            raise RuntimeError(f"embedding model must produce {EMBED_DIM} dimensions")
        return out

    def query(self, text: str) -> list[float]:
        vec = next(iter(self._load().query_embed([text]))).tolist()
        if len(vec) != EMBED_DIM:
            raise RuntimeError(f"embedding model must produce {EMBED_DIM} dimensions")
        return vec


@lru_cache(maxsize=1)
def get_embedder() -> Embedder:
    s = get_settings()
    cache = s.embed_cache_dir.expanduser().resolve()
    cache.mkdir(parents=True, exist_ok=True)
    return Embedder(s.embed_model, str(cache))
