"""Match a request to descriptions and utterance examples, including unseen tools."""
from dataclasses import dataclass
from math import log
import re

import numpy as np

from .model import words
from .encoder import normalize

MAX_EXAMPLES = 14


def examples(plugin):
    """Read optional natural language metadata only. Never pass a call schema to the model."""
    from hydra.hydra_tool_index import _usage_arguments
    declared = getattr(plugin, "routing_examples", ())
    candidates = list(declared[:5]) if isinstance(declared, (list, tuple)) else []
    calls = getattr(plugin, "example_calls", ())
    for raw in [getattr(plugin, "usage", ""), *(calls[:5] if isinstance(calls, (list, tuple)) else ())]:
        if not isinstance(raw, (str, dict)):
            continue
        arguments = raw.get("arguments") if isinstance(raw, dict) else _usage_arguments(raw)
        if not isinstance(arguments, dict):
            continue
        for field in ("request", "query", "instruction"):
            candidates.append(arguments.get(field))
    clean = []
    for item in candidates:
        if not isinstance(item, str) or len(item) > 240 or re.search(r"[{}<>|]|\bONE\b", item):
            continue
        text = " ".join(item.split())
        if 3 <= len(text.split()) <= 40 and text not in clean:
            clean.append(text)
    return tuple(clean[:5])


def terms(text):
    tokens = [t for t in words(text) if len(t) > 1]
    return set(tokens) | {a + " " + b for a, b in zip(tokens, tokens[1:])}


@dataclass
class References:
    ids: tuple
    vectors: np.ndarray
    counts: np.ndarray
    vocabulary: tuple

    def __post_init__(self):
        # Entries hold description, ID and up to MAX_EXAMPLES queries.
        self.centers = normalize(self.vectors[:, 2:].sum(axis=1) + self.vectors[:, 0])
        index = {}
        for i, row in enumerate(self.vocabulary):
            for term in row:
                index.setdefault(term, []).append(i)
        self.postings = {k: (np.asarray(v), log((1 + len(self.ids)) / len(v))) for k, v in index.items()}

    def set_direction(self, weights, bias):
        self.direction = (weights, bias)
        logits = (self.vectors @ weights + bias).reshape(len(self.ids), -1)
        valid = np.arange(logits.shape[1])[None, :] < (self.counts[:, None] + 2)
        valid[:, 1] = False
        self.operation = np.sum(np.where(valid, np.tanh(logits / 2), 0), axis=1) / (self.counts + 1)

    def features(self, text, vector):
        weights, bias = self.direction
        intent = np.tanh((vector @ weights + bias).item() / 2)
        sims = self.vectors @ vector
        # The padding vector is zero. For descriptions without examples,
        # use the description as the nearest reference.
        best = np.where(self.counts > 0, sims[:, 2:].max(axis=1), sims[:, 0])
        mean = self.centers @ vector
        hits = np.zeros(len(self.ids))
        peak = np.zeros(len(self.ids))
        total = 0.
        for word in sorted(terms(text)):
            if word in self.postings:
                where, strength = self.postings[word]
                total += strength
                hits[where] += strength
                peak[where] = np.maximum(peak[where], strength)
        return np.column_stack((sims[:, 0], sims[:, 1], best, mean, hits / max(1., total),
                                peak, np.minimum(20, hits), np.log1p(self.counts), self.operation * intent))

    @classmethod
    def build(cls, rows, encoder):
        """Rows are (id, description, example utterances)."""
        texts, sizes, lexical = [], [], []
        for key, description, samples in rows:
            items = [description, key.replace("_", " "), *samples[:MAX_EXAMPLES]]
            sizes.append(len(items) - 2)
            texts.extend(items)
            lexical.append(terms(" ".join(items)))
        embeddings = encoder.encode(texts)
        vectors = np.zeros((len(rows), MAX_EXAMPLES + 2, embeddings.shape[1]), dtype=np.float32)
        start = 0
        for i, size in enumerate(sizes):
            vectors[i, :size + 2] = embeddings[start:start + size + 2]
            start += size + 2
        return cls(tuple(r[0] for r in rows), vectors, np.array(sizes), tuple(lexical))


def scores(features, weights):
    return features @ weights


def evidence(features, ranking):
    top = int(ranking.argmax())
    gap = ranking[top] - np.partition(ranking, -2)[-2]
    return top, np.r_[ranking[top], gap, features[top]]


class Matcher:
    def __init__(self, params, width, direction):
        ids = tuple(params["support_ids"].tolist())
        shapes = {"support_vec": (len(ids), MAX_EXAMPLES + 2, width),
                  "support_count": (len(ids),), "support_rank": (9,), "support_quality": (11,),
                  "support_bias": ()}
        for key, shape in shapes.items():
            if params[key].shape != shape or not np.isfinite(params[key]).all():
                raise ValueError(f"Invalid reference weights for {key}")
        if (len(ids) < 2 or len(set(ids)) != len(ids) or not all(ids)
                or params["support_words"].shape != (len(ids),)
                or np.any(params["support_count"] < 0) or np.any(params["support_count"] > MAX_EXAMPLES)):
            raise ValueError("Invalid capability index")
        self.base = References(ids, params["support_vec"].astype(np.float32),
                               params["support_count"], tuple(set(s.split("\n")) for s in params["support_words"]))
        self.base.set_direction(*direction)
        self.weights = params["support_rank"]
        self.quality = params["support_quality"]
        self.bias = params["support_bias"]
        self.positions = {name: i for i, name in enumerate(ids)}

    def extend(self, extra, encoder):
        if not extra:
            return self.base
        new = References.build(extra, encoder)
        # Keep absent tools as competing evidence. Dropping a capability
        # must not promote an unrelated alternative into a shortcut.
        refs = References(self.base.ids + new.ids, np.concatenate((self.base.vectors, new.vectors)),
                          np.r_[self.base.counts, new.counts], self.base.vocabulary + new.vocabulary)
        refs.set_direction(*self.base.direction)
        return refs

    def match(self, index, text, vector):
        features = index.features(text, vector)
        top, support = evidence(features, scores(features, self.weights))
        certainty = float(1 / (1 + np.exp(-np.clip(support @ self.quality + self.bias, -50, 50))))
        return top, certainty
