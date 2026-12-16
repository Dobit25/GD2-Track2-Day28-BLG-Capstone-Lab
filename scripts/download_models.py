"""Download the multilingual 384-dim embedding model into ./models for offline vllm-embedding serving."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODEL_ID = os.getenv(
    "EMBEDDING_MODEL_NAME",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)
TARGET_DIR = ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2"


def main() -> None:
    if (TARGET_DIR / "config.json").exists():
        print(f"Embedding model already present at {TARGET_DIR}")
        return

    TARGET_DIR.parent.mkdir(parents=True, exist_ok=True)
    try:
        from huggingface_hub import snapshot_download
    except ImportError:
        print("Installing huggingface_hub locally to download embedding model...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "huggingface_hub"])
        from huggingface_hub import snapshot_download

    print(f"Downloading {MODEL_ID} -> {TARGET_DIR} ...")
    snapshot_download(
        repo_id=MODEL_ID,
        local_dir=str(TARGET_DIR),
        local_dir_use_symlinks=False,
        ignore_patterns=["*.onnx", "*.h5", "*.msgpack", "*.ot", "onnx/*", "openvino/*"],
    )
    print(f"Downloaded model cleanly to {TARGET_DIR}")


if __name__ == "__main__":
    main()

