"""Train an optional specialist for frequent intents. Training reads no user history."""
import argparse
from collections import Counter
from hashlib import sha256
from pathlib import Path

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold
from threadpoolctl import threadpool_limits

from tater.llm.decision.encoder import BACKBONES, Encoder, normalize
from .composition import samples
from tater.llm.decision.intents import confidence_features, signature
from .intent_data import ALTERNATIVES, synthetic
from .massive import examples
from tater.llm.decision.model import ngrams, words


def training(folder):
    from hydra import DECISION_ROUTER_BENCHMARK_CASES

    # Discard collisions with the pre-existing built-in developer benchmark.
    reserved = {tuple(words(c["message"])) for c in DECISION_ROUTER_BENCHMARK_CASES}
    records = {}
    for text, label in synthetic():
        records.setdefault(tuple(words(text)), (text, label))
    for text, label, _ in examples(folder, "train"):
        key = tuple(words(text))
        if key and key not in reserved:
            records.setdefault(key, (text, label))
    return list(records.values())


def embed(root, backbone, texts):
    # Quantized batch outputs depend on their neighbors. Reuse only an exact,
    # ordered corpus match so that a warm cache gives the same model as a fresh fit.
    path = root / "features.npz"
    digest = sha256(repr((BACKBONES[backbone], 24)).encode())
    for text in texts:
        digest.update(sha256(text.encode()).digest())
    key = digest.hexdigest()
    if path.exists():
        with np.load(path, allow_pickle=False) as arrays:
            if "key" in arrays and arrays["key"] == key:
                return arrays["vectors"]
    vectors = Encoder(root, backbone).encode(texts, batch_size=24)
    np.savez(path, key=key, vectors=vectors)
    return vectors


def fit_classifier(x, y):
    weights = np.bincount(y).astype(float)
    # Limit the influence of very frequent public intents relative to smaller families.
    scale = np.clip((50 / weights) ** .6, .15, 3.)
    return LogisticRegression(C=22, max_iter=350, tol=.0001).fit(x, y, sample_weight=scale[y])


def fit_composition(extra=()):
    rows = list(samples()) + list(extra)
    tokens = [ngrams(text) for text, _ in rows]
    counts = Counter(token for row in tokens for token in row)
    vocabulary = {g: i for i, g in enumerate(sorted(k for k, n in counts.items() if n >= 12))}
    x = np.zeros((len(rows), len(vocabulary)), dtype=np.float32)
    for i, row in enumerate(tokens):
        x[i, [vocabulary[g] for g in row if g in vocabulary]] = 1
    model = LogisticRegression(C=3, max_iter=300).fit(x, [flag for _, flag in rows])
    return dict(vocabulary=list(vocabulary), defer_w=model.coef_[0], defer_b=model.intercept_[0])


def prototypes(x, y):
    return np.stack([normalize(x[y == label].mean(axis=0)) for label in np.unique(y)])


def known_signatures(folder):
    """Bind specialist targets to exact catalog entries, without saving descriptions."""
    import json
    from hydra import DECISION_ROUTER_BENCHMARK_TOOLS, _short_text

    tools = list(DECISION_ROUTER_BENCHMARK_TOOLS)
    snapshot = folder / "catalog.json"
    if snapshot.exists():
        tools.extend(json.loads(snapshot.read_text()))
    return sorted({signature(row["id"], _short_text(row["description"], limit=96)) for row in tools})


@threadpool_limits.wrap(limits=3)
def fit(root, folder):
    with np.load(root / "router.npz", allow_pickle=False) as base:
        backbone = str(base["backbone"])
    records = training(folder)
    texts, labels = zip(*records)
    names, y = np.unique(labels, return_inverse=True)
    vectors = embed(root, backbone, texts)
    center = vectors.mean(axis=0)
    x = normalize(vectors - center)
    print(backbone, len(texts), "unique utterances", len(names), "classes", flush=True)
    known, correct = [], []
    hits = 0
    for train, held in StratifiedKFold(4, shuffle=True, random_state=72).split(x, y):
        classifier = fit_classifier(x[train], y[train])
        scores = classifier.decision_function(x[held])
        hits += int((scores.argmax(axis=1) == y[held]).sum())
        sims = x[held] @ prototypes(x[train], y[train]).T
        known.extend(confidence_features(scores, sims))
        correct.extend(scores.argmax(axis=1) == y[held])
        # Simulate out-of-scope intents by hiding the true class and its prototype.
        idx = np.arange(0, len(held), 4)
        scores[idx, y[held[idx]]] = -np.inf
        sims[idx, y[held[idx]]] = -np.inf
        known.extend(confidence_features(scores[idx], sims[idx]))
        correct.extend([False] * len(idx))
    calibration = LogisticRegression(C=5, max_iter=300).fit(known, correct)
    classifier = fit_classifier(x, y)
    targets = ["|".join((name, *ALTERNATIVES.get(name, ()))) for name in names]
    np.savez_compressed(root / "intents.npz", backbone=backbone, targets=targets, center=center,
                        **fit_composition(),
                        signatures=known_signatures(root.parent),
                        weights=classifier.coef_.T, bias=classifier.intercept_, means=prototypes(x, y),
                        reliability=calibration.coef_[0], intercept=calibration.intercept_[0])
    print("Out-of-fold training accuracy", round(hits / len(y), 3), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--massive", type=Path)
    args = parser.parse_args()
    fit(args.root, args.massive or args.root.parent / "massive")
