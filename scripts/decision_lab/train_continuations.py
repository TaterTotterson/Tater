"""Fit the conversation classifiers in the Tater Dual v1 model package offline."""
import argparse
from collections import Counter
from hashlib import sha256
from pathlib import Path

import numpy as np
from scipy.sparse import csr_matrix, hstack
from sklearn.linear_model import LogisticRegression
from threadpoolctl import threadpool_limits

from tater.llm.decision.encoder import Encoder
from tater.llm.decision.ranking import form_features
from .continuation_data import training_rows


def fit(rows, vectors):
    keys = [form_features(text) for text in rows]
    counts = Counter(term for features in keys for term in features)
    vocab = {g: i for i, g in enumerate(sorted(k for k, n in counts.items() if n >= 8))}
    i, j = zip(*((i, vocab[g]) for i, grams in enumerate(keys) for g in sorted(grams) if g in vocab))
    bow = csr_matrix((np.full(len(i), .6), (i, j)), shape=(len(rows), len(vocab)))
    x = hstack([np.stack([vectors[t] for t in rows]) * 6, bow], format="csr")
    y = np.asarray(list(rows.values()))
    model = LogisticRegression(C=5, class_weight="balanced", max_iter=500, solver="lbfgs", tol=.00001).fit(x, y)
    return dict(vocab=np.asarray(list(vocab)), labels=model.classes_,
                weights=model.coef_.T.astype(np.float32), bias=model.intercept_.astype(np.float32))


@threadpool_limits.wrap(limits=3)
def train(root, destination, cache):
    rows = training_rows()
    texts = list(dict.fromkeys(t for group in rows for t in group))
    print("Utterances", len(texts), "training counts", *[Counter(g.values()) for g in rows], flush=True)
    cache.mkdir(exist_ok=True, parents=True)
    output = {}
    for name in ("bge", "minilm"):
        encoder = Encoder(root / name, name)
        key = sha256(repr(texts).encode()).hexdigest()
        path = cache / (name + "-" + key + ".npy")
        if not path.exists():
            print("Encoding", name, flush=True)
            np.save(path, encoder.encode(texts, batch_size=24))
        vectors = dict(zip(texts, np.load(path, allow_pickle=False), strict=True))
        for task, records in zip(("request", "anchor"), rows, strict=True):
            for k, value in fit(records, vectors).items():
                output[f"{name}_{task}_{k}"] = value
            print(name, task, "fitted", flush=True)
    np.savez_compressed(destination, **output)
    print(destination, destination.stat().st_size, sha256(destination.read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(".runtime/hydra-router-lab/continuations"))
    args = parser.parse_args()
    train(args.model, args.output, args.cache)
