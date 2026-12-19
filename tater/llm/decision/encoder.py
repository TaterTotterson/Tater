"""Local ONNX text features. Training and reference evaluations default to CPU."""
from contextlib import nullcontext
from hashlib import file_digest
from pathlib import Path
from threading import Lock

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer


# Repository, revision, filename, SHA-256 of the graph and tokenizer, pooling.
BACKBONES = {
    "minilm": (
        "sentence-transformers/all-MiniLM-L6-v2", "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
        "model_qint8_arm64.onnx", "4278337fd0ff3c68bfb6291042cad8ab363e1d9fbc43dcb499fe91c871902474",
        "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037", "mean",
    ),
    "bge": (
        "Xenova/bge-base-en-v1.5", "4d6cd88e18e51a5e020c2c305726d76ada9c03cf",
        "model_quantized.onnx", "c9729cc84cbd0e9fecc759505d2be65916c9fe05222d7ea26c65fcb3382af38d",
        "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66", "cls",
    ),
    "large": (
        "Xenova/bge-large-en-v1.5", "dfeef6070b90658e1b391a6940efdb0925c1de6f",
        "model_quantized.onnx", "4842b56e233be1cc74770f57f63b1ebb6cf357cca3dd73fcdec35c019f8a5d6e",
        "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66", "cls",
    ),
}


def normalize(x):
    return x / np.maximum(1e-9, np.linalg.norm(x, axis=-1, keepdims=True))


def available_accelerator():
    available = set(ort.get_available_providers())
    return next((name for name in ("CUDAExecutionProvider", "ROCMExecutionProvider",
                 "MIGraphXExecutionProvider", "DmlExecutionProvider", "CoreMLExecutionProvider")
                 if name in available), None)


class Encoder:
    def __init__(self, root: Path, backbone: str, *, accelerator=None):
        _, _, filename, digest, tokenizer_digest, self.pooling = BACKBONES[backbone]
        graph = root / "onnx" / filename
        tokenizer = root / "tokenizer.json"
        for path, expected in ((graph, digest), (tokenizer, tokenizer_digest)):
            with path.open("rb") as stream:
                if file_digest(stream, "sha256").hexdigest() != expected:
                    raise ValueError(f"Unexpected checksum for {path.name}")
        self.tokenizer = Tokenizer.from_file(str(tokenizer))
        self.tokenizer.no_truncation()
        self.tokenizer.enable_padding()
        options = ort.SessionOptions()
        options.intra_op_num_threads = 4
        options.inter_op_num_threads = 1
        providers = ["CPUExecutionProvider"]
        if accelerator:
            if accelerator == "DmlExecutionProvider":
                options.enable_mem_pattern = False
                options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
            if accelerator == "CoreMLExecutionProvider":
                providers.insert(0, (accelerator, {"ModelFormat": "MLProgram", "MLComputeUnits": "CPUAndGPU"}))
            else:
                providers.insert(0, accelerator)
        self.session = ort.InferenceSession(str(graph), options, providers=providers)
        # DirectML supports a single concurrent Run per session.
        self.run_guard = Lock() if accelerator == "DmlExecutionProvider" else nullcontext()

    def encode(self, texts, batch_size=16):
        features = []
        for start in range(0, len(texts), batch_size):
            batch = self.tokenizer.encode_batch(texts[start:start + batch_size])
            if len(batch[0].ids) > 256:
                raise ValueError("Input exceeds router context")
            ids = np.asarray([x.ids for x in batch], np.int64)
            mask = np.asarray([x.attention_mask for x in batch], np.int64)
            with self.run_guard:
                hidden = self.session.run(["last_hidden_state"], {
                    "input_ids": ids, "attention_mask": mask, "token_type_ids": np.zeros_like(ids),
                })[0]
            if self.pooling == "mean":
                pooled = (hidden * mask[:, :, None].astype(np.float32)).sum(axis=1)
            else:
                pooled = hidden[:, 0]
            features.append(normalize(pooled))
        values = np.vstack(features)
        if not np.isfinite(values).all():
            raise ValueError("Invalid encoder output")
        return values
