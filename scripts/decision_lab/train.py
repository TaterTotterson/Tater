"""Train small routing and capability ranking heads. The encoder stays frozen."""
import argparse
from collections import Counter
from pathlib import Path
import random

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedGroupKFold
from threadpoolctl import threadpool_limits

from tater.llm.decision.encoder import BACKBONES, Encoder, normalize
from tater.llm.decision.model import catalog, decision_features, ngrams, pair_features, route_features
from .training_data import data, directions


@threadpool_limits.wrap(limits=1)
def fit(root, backbone):
    encoder = Encoder(root, backbone)
    capabilities, examples = data()
    texts, labels, targets = zip(*examples)
    vectors = encoder.encode(texts, batch_size=1)
    counts = Counter(g for text in texts for g in ngrams(text))
    vocab = {word: i for i, word in enumerate(sorted(g for g, n in counts.items() if n >= 4))}
    ignored = {g for g, n in counts.items() if n >= 45 and " " not in g}
    features = np.stack([route_features(t, q, vocab) for t, q in zip(texts, vectors)])
    route = LogisticRegression(C=22, max_iter=500, class_weight="balanced")
    initial = np.zeros((len(texts), 4))
    # Out-of-fold turn scores keep the second classifier from relying on a perfect
    # in-sample route prediction. Keep paraphrases from one family together.
    groups = [idx if idx is not None else i + len(capabilities) for i, idx in enumerate(targets)]
    for train, held in StratifiedGroupKFold(5, shuffle=True, random_state=100).split(features, labels, groups):
        route.fit(features[train], np.asarray(labels)[train])
        initial[held] = route.predict_proba(features[held])
    route.fit(features, labels)
    assert list(route.classes_) == ["chat", "context", "plan", "single_tool"]

    anchors = normalize(encoder.encode([a for a, b in capabilities]) +
                        .45 * encoder.encode([b for a, b in capabilities]))
    target_ids = np.array(targets)
    prototypes = normalize(np.stack([vectors[target_ids == i].mean(axis=0)
                                     for i in range(len(capabilities))]))
    rng = random.Random(319)
    x, y, metadata = [], [], []
    for j in range(4):
        entries = []
        for i, (description, label) in enumerate(capabilities):
            name = label.lower().replace(" ", "_") if j < 2 else f"plugin_{i}"
            entries.append((name, description if j % 2 == 0 else f"Use for {label.lower()}"))
        index = catalog(encoder, entries, anchors)
        for k, (text, kind, target, vector) in enumerate(zip(texts, labels, targets, vectors)):
            # Remove this utterance from the reference vector. Half of all
            # training catalogs must also generalize to a missing intent family.
            refs = prototypes
            if target is not None:
                refs = prototypes.copy()
                others = (target_ids == target) & (np.arange(len(texts)) != k)
                refs[target] = normalize(vectors[others].mean(axis=0))
            mask = target if rng.random() < .5 else None
            pairs = pair_features(text, vector, index, refs, ignored, mask)
            metadata.append((k, kind, target, pairs))
            if target is not None:
                x.append(pairs)
                y.extend(i == target for i in range(len(entries)))
    rank = LogisticRegression(C=25, max_iter=500).fit(np.vstack(x), y)
    gate_x, gate_y = [], []
    for k, kind, target, pairs in metadata:
        ids = np.arange(len(capabilities))
        rng.shuffle(ids)
        active = ids[:rng.randint(6, len(ids))]
        if target is not None:
            active = np.unique(np.append(active, target))
        history = rng.random() < (.65 if kind == "context" else .25)
        include_missing = target is not None and rng.random() < .42
        for missing in (False, True) if include_missing else (False,):
            chosen = pairs[active[active != target] if missing else active]
            scores = rank.decision_function(chosen)
            gate_x.append(decision_features(initial[k], scores, history)[0])
            gate_y.append("chat" if missing else "plan" if kind == "context" else kind)
    gate = LogisticRegression(C=3, max_iter=500).fit(np.stack(gate_x), gate_y)
    assert list(gate.classes_) == ["chat", "plan", "single_tool"]
    direction_texts, modes = zip(*directions())
    direction = LogisticRegression(C=30).fit(encoder.encode(direction_texts), modes)
    np.savez_compressed(root / "router.npz", backbone=backbone, vocab=list(vocab), ignored=sorted(ignored),
                        route_w=route.coef_.T, route_b=route.intercept_, rank_w=rank.coef_[0],
                        rank_b=rank.intercept_[0], gate_w=gate.coef_.T, gate_b=gate.intercept_,
                        direction_w=direction.coef_[0], direction_b=direction.intercept_[0],
                        anchors=anchors, prototypes=prototypes)
    print(backbone, len(texts), "route examples,", len(y), "query-tool pairs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backbone", choices=BACKBONES)
    parser.add_argument("root", type=Path)
    parser.add_argument("--download", action="store_true")
    args = parser.parse_args()
    if args.download:
        from huggingface_hub import snapshot_download
        repo, version, filename, *_ = BACKBONES[args.backbone]
        snapshot_download(repo, revision=version, local_dir=args.root,
                          allow_patterns=["tokenizer.json", "onnx/" + filename])
    fit(args.root, args.backbone)


if __name__ == "__main__":
    main()
