"""Learned open-vocabulary ranking for a Tater Dual encoder.

Compare capabilities on the same scale regardless of how they were installed.
Never normalize across the allowed list alone. A disabled tool is evidence
against choosing the closest enabled substitute.
"""
import re

import numpy as np

from .details import _NUMBERS
from .encoder import normalize
from .model import ngrams, words

WIDTH = 20


def openings(text):
    tokens = words(text)[:3]
    return [" ".join(tokens[:n]) for n in range(1, len(tokens) + 1)]


def form_features(text):
    original = re.findall(r"[a-z]+|[0-9]+", text.lower())
    row = ["^"]
    for token in original:
        if token.isdigit() or token in _NUMBERS:
            if row[-1] != "#":
                row.append("#")
        else:
            row.append(token)
    row.append("$")
    return {" ".join(row[i:i+n]) for n in (1, 2, 3) for i in range(len(row)-n+1)
            if n > 1 or 0 < i < len(row)-1}


def tokens(text):
    parts = re.findall(r"[a-z]+|[0-9]+", text.lower())
    stems = [w[:6] if not w.isdigit() else "#" for w in parts]
    return set(stems) | {a + " " + b for a, b in zip(stems, stems[1:])}


def lexical_evidence(index, size, text):
    value = np.zeros(size)
    hits = np.zeros(size)
    for term in sorted(tokens(text)):
        weights = index.get(term)
        if weights is not None:
            value[:len(weights)] += weights
            hits[:len(weights)] = np.maximum(hits[:len(weights)], weights)
    return np.column_stack((np.minimum(value, 12.), hits))


def sigmoid(x):
    return 1. / (1. + np.exp(-np.clip(x, -50, 50)))


def quality(x, scores):
    first = int(scores.argmax())
    second = int(np.argpartition(scores, -2)[-2])
    if first == second:  # Only possible for ties.
        second = int(np.argsort(-scores, kind="stable")[1])
    return first, np.r_[scores[first], min(scores[first] - scores[second], 12.),
                        x[first], x[first] - x[second]]


def prepare(refs, base, params):
    """Compute immutable metadata once per catalog, independent of user text."""
    lookup = {s.split("|")[0]: i for i, s in enumerate(params["targets"])}
    # Only the original rows can use the trained identity. A changed definition
    # that reuses an ID must earn its score using the new metadata.
    columns = np.asarray([lookup.get(name, -1) if i < base else -1
                          for i, name in enumerate(refs.ids)])
    logits = refs.vectors @ params["op_w"] + params["op_b"]
    mask = np.arange(logits.shape[1])[None, :] < (refs.counts[:, None] + 2)
    mask[:, 1] = False
    operation = np.where(mask, np.tanh(.5 * logits), 0.).sum(axis=1) / (1 + refs.counts)
    return columns, operation


def pair_matrix(refs, metadata, params, text, vector, lexical):
    """Common features for familiar and new tools, with optional specialist evidence."""
    columns, operation = metadata
    common = refs.features(text, vector)
    intent = np.tanh((vector @ params["op_w"] + params["op_b"]) * .5)
    query = normalize(vector - params["center"])
    logits = query @ params["weights"] + params["bias"]
    similarity = params["means"] @ query
    trained = columns >= 0
    prior = np.where(trained, logits[columns], 0.)
    cosine = np.where(trained, similarity[columns], 0.)
    # Centered embedding similarity complements raw cosine on short descriptions.
    best = np.max(common[:, :4], axis=1)
    return np.column_stack((common, intent * operation, abs(intent - operation),
                            best, trained, prior, cosine, trained & (columns == logits.argmax()),
                            common[:, 0] * ~trained, common[:, 4] * ~trained,
                            lexical_evidence(lexical, len(refs.ids), text)))


def open_features(query, descriptions, identifiers, params, direction, scores):
    """Estimate whether the closest live description is a genuine match."""
    top = int(scores.argmax())
    gap = scores[top] - np.partition(scores, -2)[-2] if len(scores) >= 2 else 0.
    desc = descriptions @ query
    names = identifiers @ query
    pair = np.stack((query, descriptions[top]))
    op = np.tanh((pair @ params["op_w"] + params["op_b"]) / 2)
    original = np.tanh((pair @ direction[0] + direction[1]) / 2)
    return np.array([desc[top], names[top], max(desc[top], names[top]),
                     desc[top] - desc.max(), names[top] - names.max(), scores[top], min(10., gap),
                     op[0] * op[1], abs(op[0] - op[1]), original[0] * original[1],
                     abs(original[0] - original[1]), min(len(scores), 10) / 10.])


class Ranker:
    def __init__(self, params):
        self.params = params
        width = len(params["center"])
        vocab = params["safety_vocab"]
        shapes = {"open_w": (12,), "open_b": (), "op_w": (width,), "op_b": (), "rank4_w": (WIDTH,),
                  "quality_w": (2 + 2 * WIDTH,), "quality_b": (),
                  "safety_w": (len(vocab),), "safety_b": ()}
        n = len(params["support_ids"])
        shapes.update(confirm_center=(width,), confirm_weights=(width, n), confirm_bias=(n,),
                      confirm_means=(n, width), confirm_reliability=(4,), confirm_intercept=())
        if vocab.ndim != 1 or len(set(vocab)) != len(vocab):
            raise ValueError("Invalid safety vocabulary")
        for key, shape in shapes.items():
            if params[key].shape != shape or not np.isfinite(params[key]).all():
                raise ValueError(f"Invalid routing weights for {key}")
        matrix = params["lexical"]
        if (matrix.shape != (len(params["terms"]), len(params["support_ids"]))
                or not np.isfinite(matrix).all()):
            raise ValueError("Invalid capability evidence")
        self.lexical = dict(zip(params["terms"], matrix, strict=True))
        self.safety = dict(zip(vocab, params["safety_w"], strict=True))
        names, values = params["openings"], params["opening_effect"]
        if (names.ndim != 1 or len(set(names)) != len(names) or names.shape != values.shape
                or not np.isfinite(values).all() or np.any(abs(values) > 1)):
            raise ValueError("Invalid operation vocabulary")
        self.effect = dict(zip(names, values, strict=True))
        self.form = dict(zip(params["form_vocab"], params["form_w"], strict=True))
        if (len(self.form) != len(params["form_vocab"]) or params["form_b"].shape != ()
                or not np.isfinite(params["form_w"]).all() or not np.isfinite(params["form_b"])):
            raise ValueError("Invalid authorization classifier")

    def direction(self, text, semantic, minimum):
        # A frequent phrase can clarify an ambiguous embedding. Defer when
        # the opening and the full sentence give strong conflicting evidence.
        prefix = next((self.effect[k] for k in reversed(openings(text)) if k in self.effect), 0.)
        if abs(prefix) >= .8:
            if semantic * np.sign(prefix) < -.6:
                return 0
            return int(np.sign(prefix))
        return int(np.sign(semantic)) if abs(semantic) >= minimum else 0

    def immediate(self, text):
        return float(sigmoid(self.params["form_b"] + sum(
            self.form.get(key, 0.) for key in sorted(form_features(text)))))

    def confirm(self, vector):
        from .intents import confidence_features
        p = self.params
        x = normalize(vector - p["confirm_center"])
        logits = x @ p["confirm_weights"] + p["confirm_bias"]
        features = confidence_features(logits[None, :], (x @ p["confirm_means"].T)[None, :])
        score = sigmoid(features[0] @ p["confirm_reliability"] + p["confirm_intercept"])
        return int(logits.argmax()), float(score)

    def score(self, index, text, vector):
        p = self.params
        x = pair_matrix(index.references, index.metadata, p, text, vector, self.lexical)
        scores = x @ p["rank4_w"]
        top, evidence = quality(x, scores)
        certainty = float(sigmoid(evidence @ p["quality_w"] + p["quality_b"]))
        return top, certainty

    def live_score(self, index, vector, scores):
        p = self.params
        info = open_features(vector, index.desc, index.label, p, index.references.direction, scores)
        return float(sigmoid(info @ p["open_w"] + p["open_b"]))

    def safe(self, text):
        return float(sigmoid(self.params["safety_b"] + sum(
            self.safety.get(key, 0.) for key in sorted(ngrams(text)))))
