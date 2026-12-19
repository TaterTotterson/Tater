"""Lightweight check for missing information before skipping Hydra's planner."""
import re

import numpy as np

from .model import words

SLOTS = ("quantity", "identifier", "date", "time", "content")
_NUMBERS = frozenset("""
zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen
fifteen sixteen seventeen eighteen nineteen twenty thirty forty fifty sixty seventy eighty
ninety hundred thousand million billion dozen half quarter
""".split())


def features(text):
    # Represent the number itself, including spoken numbers and alphanumeric IDs,
    # without learning which particular values were present in the examples.
    tokens = []
    for word in words(text):
        if word in _NUMBERS or re.search(r"\d", word):
            word = "#"
        if word != "#" or not tokens or tokens[-1] != "#":
            tokens.append(word)
    result = set(tokens) | {" ".join(pair) for pair in zip(tokens, tokens[1:])}
    # Preserve relations such as a preposition governing a multi-word noun.
    for distance in (2, 3):
        result.update(a + " * " + b for a, b in zip(tokens, tokens[distance:]))
    return result


class DetailCheck:
    def __init__(self, path):
        with np.load(path, allow_pickle=False) as data:
            if tuple(data["slots"]) != SLOTS:
                raise ValueError("Incompatible detail checks")
            self.vocab = {word: i for i, word in enumerate(data["vocabulary"])}
            self.weights = data["weights"]
            self.bias = data["bias"]
            self.omission = None
            if "omission_vocab" in data:
                terms, weights, bias = data["omission_vocab"], data["omission_w"], data["omission_b"]
                if (terms.ndim != 1 or terms.shape != weights.shape or bias.shape != ()
                        or not np.isfinite(weights).all() or not np.isfinite(bias)):
                    raise ValueError("Invalid request completeness weights")
                self.omission = dict(zip(terms, weights, strict=True)), float(bias)
        if (self.weights.shape != (len(self.vocab), 2, len(SLOTS))
                or self.bias.shape != (2, len(SLOTS))
                or not np.isfinite(self.weights).all() or not np.isfinite(self.bias).all()):
            raise ValueError("Invalid detail weights")

    def scores(self, text, kind):
        indices = sorted(self.vocab[k] for k in features(text) if k in self.vocab)
        scores = self.bias[kind] + self.weights[indices, kind].sum(axis=0)
        return 1. / (1. + np.exp(-np.clip(scores, -50., 50.)))

    def missing(self, description, request):
        # A tool may accept several operations with different required fields.
        # Check the requested operation before checking shared requirements.
        if self.omission is not None:
            weights, bias = self.omission
            score = bias + sum(weights.get(g, 0.) for g in sorted(features(request)))
            if score > np.log(9.):  # Only veto with greater than 90% confidence.
                return ["incomplete_request"]
        required = self.scores(description, 0)
        present = self.scores(request, 1)
        return [slot for slot, need, found in zip(SLOTS, required, present, strict=True)
                if need >= .75 and found < .5]
