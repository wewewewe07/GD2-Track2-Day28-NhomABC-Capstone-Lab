#!/usr/bin/env python3
"""Download multilingual 384-dim embedding model for offline vllm-embedding serving (zero pip deps)."""
from __future__ import annotations

import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

from init_env import ENV_PATH, ensure_env, parse_env_file

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_MODEL_ID = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"

SKIP_PREFIXES = ("onnx/", "openvino/", ".git")
SKIP_EXTENSIONS = (".h5", ".ot", ".msgpack", ".onnx", ".onnx_data")


def model_subdir(model_id: str) -> str:
    return model_id.strip().rstrip("/").split("/")[-1]


def resolve_target_dir(env: dict[str, str]) -> Path:
    models_root = Path(env.get("MODELS_DIR", "./models"))
    if not models_root.is_absolute():
        models_root = (ROOT / models_root).resolve()
    model_id = env.get("EMBEDDING_MODEL_ID", DEFAULT_MODEL_ID)
    return models_root / model_subdir(model_id)


def is_model_ready(target_dir: Path) -> bool:
    marker = target_dir / ".complete"
    cfg = target_dir / "config.json"
    weights_st = target_dir / "model.safetensors"
    weights_bin = target_dir / "pytorch_model.bin"
    return (
        marker.is_file()
        and cfg.is_file()
        and cfg.stat().st_size > 50
        and (
            (weights_st.is_file() and weights_st.stat().st_size > 1_000_000)
            or (weights_bin.is_file() and weights_bin.stat().st_size > 1_000_000)
        )
    )


def download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "vin-day28-models/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as out:
        total = int(resp.headers.get("Content-Length") or 0)
        downloaded = 0
        while True:
            chunk = resp.read(1024 * 256)
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            if total > 10 * 1024 * 1024:
                pct = downloaded * 100 // total
                print(
                    f"\r  -> {dest.name}: {downloaded // (1024*1024)} / {total // (1024*1024)} MiB ({pct}%)",
                    end="",
                    flush=True,
                )
    if total > 10 * 1024 * 1024:
        print()
    tmp.replace(dest)


def main() -> int:
    ensure_env()
    env = parse_env_file(ENV_PATH)
    model_id = env.get("EMBEDDING_MODEL_ID", DEFAULT_MODEL_ID)
    target_dir = resolve_target_dir(env)

    if is_model_ready(target_dir):
        print(f"[models] Mô hình embedding đã sẵn sàng tại: {target_dir}")
        return 0

    marker = target_dir / ".complete"
    if marker.exists():
        marker.unlink()

    print(f"[models] Đang tải/kiểm tra mô hình '{model_id}' tại '{target_dir}' ...")
    api_url = f"https://huggingface.co/api/models/{model_id}"
    req = urllib.request.Request(api_url, headers={"User-Agent": "vin-day28-models/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        meta = json.loads(resp.read().decode("utf-8"))

    siblings = [s["rfilename"] for s in meta.get("siblings", []) if "rfilename" in s]
    has_safetensors = "model.safetensors" in siblings

    selected: list[str] = []
    for fname in siblings:
        if fname.startswith(SKIP_PREFIXES) or fname.endswith(SKIP_EXTENSIONS):
            continue
        if fname in ("README.md", "gitattributes", ".gitattributes"):
            continue
        if has_safetensors and fname == "pytorch_model.bin":
            continue
        selected.append(fname)

    for fname in selected:
        dest = target_dir / fname
        if dest.is_file() and dest.stat().st_size > 0:
            continue
        quoted = "/".join(urllib.parse.quote(part, safe="") for part in fname.split("/"))
        file_url = f"https://huggingface.co/{model_id}/resolve/main/{quoted}"
        print(f"[models] Tải {fname} ...")
        download_file(file_url, dest)

    marker.write_text(f"{model_id}\n", encoding="utf-8")
    if not is_model_ready(target_dir):
        marker.unlink(missing_ok=True)
        print("[models] LỖI: Không tìm thấy config.json hoặc file trọng số sau khi tải.", file=sys.stderr)
        return 1

    print(f"[models] Hoàn tất tải mô hình embedding tại {target_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
