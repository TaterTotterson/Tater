"""Train all Hydra questions using one frozen encoder and synthetic dialogue labels."""
import argparse
from collections import Counter
from pathlib import Path

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits

from tater.llm.decision.model import Router, catalog, ngrams, pair_features
from tater.llm.decision.multi import QUESTIONS, ROUTES, match_features, shared_features
from .multi_data import turns
from .training_data import data


def train_match(router, samples, embeddings, flags):
    """Learn whether the best-scoring tool could actually complete a standalone request."""
    domains, _ = data()
    rng = np.random.default_rng(811)
    p = router.params
    features, correct, weights = [], [], []
    gate_features, routes = [], []
    for variant in range(4):
        entries = []
        for i, (desc, label) in enumerate(domains):
            name = label.lower().replace(" ", "_") if variant % 2 else f"action_{i}"
            description = desc if variant < 2 else f"Use when a user wants {label.lower()}."
            entries.append((name, description))
        index = catalog(router.encoder, entries, p["anchors"])
        for k, turn in enumerate(samples):
            # Mask the matching reference family, as for a previously unseen plugin.
            pairs = pair_features(turn.text, embeddings[turn.text], index, p["prototypes"],
                                  router.ignored, mask=turn.target)
            logits = pairs @ p["rank_w"] + p["rank_b"]
            other = np.arange(len(domains))
            if turn.target is not None:
                other = np.delete(other, turn.target)
            subset = rng.choice(other, size=rng.integers(1, len(other) + 1), replace=False)
            active = subset if turn.target is None else np.append(subset, turn.target)
            if variant == 1 and turn.target is not None and rng.random() < .25:
                active = np.array([turn.target])
            gate_features.append(np.r_[flags[k], match_features(logits[active])])
            routes.append(turn.route)
            if turn.target is not None:
                # Train with one missing capability example for every four supported ones.
                if variant == 0:
                    gate_features.append(np.r_[flags[k], match_features(logits[subset])])
                    routes.append("chat")
                for ids, weight in ((active, 1.), (subset, .25)):
                    scores = logits[ids]
                    features.append(match_features(scores))
                    correct.append(ids[scores.argmax()] == turn.target)
                    weights.append(weight)
    match = LogisticRegression(max_iter=500).fit(np.stack(features), correct, sample_weight=weights)
    gate = LogisticRegression(max_iter=500).fit(np.stack(gate_features), routes)
    assert tuple(gate.classes_) == ROUTES
    return match, gate


@threadpool_limits.wrap(limits=1)
def fit(root):
    router = Router(root)
    samples = list(turns())
    texts = list(dict.fromkeys(s for t in samples for s in (t.text, t.previous) if s))
    embeddings = dict(zip(texts, router.encoder.encode(texts), strict=True))
    counts = Counter(t for text in texts for t in ngrams(text))
    vocab = {key: i for i, key in enumerate(sorted(k for k, count in counts.items() if count >= 3))}
    features = [shared_features(t.text, np.stack([embeddings[s] for s in (t.text, t.previous) if s]),
                                vocab) for t in samples]
    common, pairs = map(np.stack, zip(*features))
    weights, bias = [], []
    # Keep repeated prompts together and train the route combiner on predictions
    # from classifiers that did not see that particular prompt during fitting.
    groups = [t.text.casefold() for t in samples]
    held_out = np.zeros((len(samples), len(QUESTIONS)))
    for i, name in enumerate(QUESTIONS):
        labels = np.asarray([name in t.tags for t in samples])
        x = np.column_stack((common, pairs)) if name == "context" else common
        weight = "balanced" if name in {"negated", "multiple", "conditional"} else None
        head = LogisticRegression(C=12, max_iter=500, class_weight=weight)
        for train, held in GroupKFold(4).split(x, labels, groups):
            head.fit(x[train], labels[train])
            held_out[held, i] = head.predict_proba(x[held])[:, 1]
        head.fit(x, labels)
        weights.append(head.coef_[0, :common.shape[1]])
        bias.append(head.intercept_[0])
        if name == "context":
            context_w = head.coef_[0, common.shape[1]:]
    match, gate = train_match(router, samples, embeddings, held_out)
    np.savez_compressed(root / "multi.npz", backbone=router.params["backbone"], questions=QUESTIONS,
                        match_w=match.coef_[0], match_b=match.intercept_[0],
                        gate_w=gate.coef_.T, gate_b=gate.intercept_,
                        vocab=list(vocab), weights=np.column_stack(weights), bias=bias, context_w=context_w)
    print(str(router.params["backbone"]), len(samples), "turns,", len(QUESTIONS), "binary questions")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    fit(parser.parse_args().root)
