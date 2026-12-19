"""Experimental Hydra decision router. One local encoder pass per turn, no actions."""

import asyncio
from dataclasses import dataclass
import re
import time

import numpy as np

from .encoder import Encoder, normalize


def words(text):
    return re.findall(r"[a-z0-9]+", text.lower())


def ngrams(text):
    tokens = ["^", *words(text), "$"]
    return set(tokens[1:-1]) | {" ".join(pair) for pair in zip(tokens, tokens[1:])}


def route_features(text, vector, vocab):
    # Word order and length complement the encoder for short/compound speech.
    counts = np.zeros(len(vocab) + 1, dtype=np.float32)
    for gram in ngrams(text):
        if gram in vocab:
            counts[vocab[gram]] = 0.42
    counts[-1] = np.log1p(len(words(text))) * .08
    return np.concatenate((vector, counts))


@dataclass
class Catalog:
    names: tuple
    desc: np.ndarray
    label: np.ndarray
    tokens: list
    transfer: np.ndarray
    recognized: frozenset | None = None
    references: object | None = None
    metadata: tuple | None = None
    live_descriptions: dict | None = None


def catalog(encoder, entries, anchors, *, vectors=None):
    # Only metadata from the current allow-list can produce a result.
    names, desc = zip(*entries)
    labels = [name.replace("_", " ") for name in names]
    if vectors is None:
        vectors = encoder.encode(list(desc) + labels)
    descriptions, identifiers = np.split(vectors, 2)
    transfer = normalize(descriptions + .45 * identifiers) @ anchors.T
    return Catalog(names, descriptions, identifiers,
                   [set(words(d + " " + n)) for d, n in zip(desc, labels)], transfer)


def pair_features(text, query, index, prototypes, ignored, mask=None):
    """Term overlap, independent semantic match and similarity via training intents."""
    desc = index.desc @ query
    name = index.label @ query
    terms = set(words(text)) - ignored
    hits = np.array([len(terms & tokens) for tokens in index.tokens])
    sim = prototypes @ query
    if mask is not None:
        sim[mask] = -1
    # Does some example family match both the utterance and the capability?
    joint = np.minimum(sim[None, :], index.transfer).max(axis=1)
    return np.column_stack((desc, name, np.maximum(name, desc), joint,
                            np.minimum(hits, 3), hits > 0, hits / max(len(terms), 1)))


def softmax(logits):
    exp = np.exp(logits - logits.max())
    return exp / exp.sum()


def decision_features(initial, logits, has_history):
    winner = int(logits.argmax())
    gap = logits[winner] - np.max(np.delete(logits, winner)) if len(logits) > 1 else 6.
    return np.r_[initial, initial[1] * has_history,
                 logits[winner] * .15, min(gap, 6.) * .15], winner


class Router:
    """Local research candidate with the same async interface as Hydra's decision router."""

    def __init__(self, root, *, accelerator=None):
        with np.load(root / "router.npz", allow_pickle=False) as arrays:
            self.params = dict(arrays)
        self.encoder = Encoder(root, str(self.params["backbone"]), accelerator=accelerator)
        self.vocab = {word: i for i, word in enumerate(self.params["vocab"])}
        self.ignored = set(self.params["ignored"])
        self._catalog = ((), None)

    def index(self, entries):
        key, index = self._catalog
        if entries != key:
            index = catalog(self.encoder, entries, self.params["anchors"]) if entries else None
            self._catalog = (entries, index)
        return index

    def score(self, text, query, index, has_history):
        p = self.params
        features = route_features(text, query, self.vocab)
        initial = softmax(features @ p["route_w"] + p["route_b"])
        if index is None:
            plan = initial[1] + initial[2]
            return initial, np.array([1 - plan, plan, 0.]), np.empty(0), 1.
        pairs = pair_features(text, query, index, p["prototypes"], self.ignored)
        logits = pairs @ p["rank_w"] + p["rank_b"]
        meta, winner = decision_features(initial, logits, has_history)
        probabilities = softmax(meta @ p["gate_w"] + p["gate_b"])
        # A close topic match alone cannot justify replacing a read with a change or vice versa.
        direction = np.stack([query, index.desc[winner]]) @ p["direction_w"] + p["direction_b"]
        user_action, tool_action = 1 / (1 + np.exp(-direction))
        agreement = float(1 - abs(user_action - tool_action) ** 2)
        return initial, probabilities, logits, agreement

    def predict(self, text, entries, history=()):
        query = self.encoder.encode([text])[0]
        index = self.index(entries)
        initial, probabilities, logits, agreement = self.score(text, query, index, bool(history))
        choice = ("chat", "plan", "single_tool")[int(probabilities.argmax())]
        score = float(probabilities.max())
        candidate = ""
        tool_score = score if entries else 1.
        if choice == "single_tool":
            winner = int(logits.argmax())
            candidate = index.names[winner]
            tool_score = min(float(softmax(logits)[winner]), agreement)
        if entries and choice == "chat" and initial[3] > .5:
            # Suspected unsupported request. Let Hydra double-check the capability list.
            tool_score = min(tool_score, float(1 - initial[3]))
        return dict(choice=choice, probability=score, confidence=min(score, tool_score),
                    tool=candidate, tool_probability=tool_score)

    async def route(self, *, model, current_user_text, platform, available_tools, recent_history=None,
                    previous_action=None):
        from hydra import _chat_history_window, _short_text
        started = time.perf_counter()
        available_tools = tuple(available_tools)
        entries = tuple(sorted({
            item["id"]: _short_text(item.get("description") or item["id"].replace("_", " "), limit=96)
            for item in available_tools if item.get("id") and item["id"] != "none"
        }.items()))
        if getattr(self, "matcher", None) is not None:
            samples = {t["id"]: t.get("routing_examples") for t in available_tools if t.get("id")}

            def sentences(value):
                if not isinstance(value, (tuple, list)):
                    return ()
                return tuple(t for t in value[:5] if isinstance(t, str) and 0 < len(t) <= 240)

            entries = tuple((name, desc, sentences(samples[name])) for name, desc in entries)
        history = _chat_history_window(recent_history or [], max_items=4)
        extra = {"previous_action": previous_action} if previous_action is not None else {}
        result = await asyncio.to_thread(self.predict, current_user_text, entries, history, **extra)
        result.update(usage={}, elapsed_ms=round((time.perf_counter() - started) * 1000, 3))
        return result
