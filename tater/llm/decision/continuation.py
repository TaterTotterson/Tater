"""Small conversation classifiers using the two existing Tater Dual encoders."""
import numpy as np

from .intents import limit_support
from .model import ngrams, softmax
from .multi import ROUTES, choice
from .ranking import form_features, sigmoid


class Head:
    def __init__(self, data, prefix, width):
        vocab, self.labels, self.weights, self.bias = (
            data[prefix + key] for key in ("vocab", "labels", "weights", "bias"))
        if (vocab.ndim != 1 or len(set(vocab)) != len(vocab)
                or self.labels.ndim != 1 or len(set(self.labels)) != len(self.labels)
                or self.weights.shape != (width + len(vocab), len(self.labels))
                or self.bias.shape != self.labels.shape
                or not np.isfinite(self.weights).all() or not np.isfinite(self.bias).all()):
            raise ValueError("Invalid conversation weights")
        self.vocab = {word: i + width for i, word in enumerate(vocab)}

    def predict(self, text, vector):
        rows = sorted(self.vocab[g] for g in form_features(text) if g in self.vocab)
        logits = (6 * vector) @ self.weights[:len(vector)] + .6 * self.weights[rows].sum(axis=0)
        scores = softmax(logits + self.bias)
        best = scores.argmax()
        return int(self.labels[best]), float(scores[best])


class Conversation:
    def __init__(self, model, data):
        name = str(model.params["backbone"])
        width = model.params["anchors"].shape[1]
        self.request = Head(data, name + "_request_", width)
        self.anchor = Head(data, name + "_anchor_", width)
        if set(self.request.labels) != set(self.anchor.labels) | {1}:
            raise ValueError("Incompatible conversation heads")

    @staticmethod
    def attach(path, *models):
        with np.load(path, allow_pickle=False) as data:
            for model in models:
                if model.ranker is not None:
                    model.conversation = Conversation(model, data)

    def predict(self, model, text, entries, history, previous):
        index = model.index(entries)
        query = model.encoder.encode([text])
        kind, confidence = self.request.predict(text, query[0])
        # Score complete requests on their own. Retain v1's history-aware
        # decision for uncertain requests and those requiring planning.
        result = model.decide(text, index, query)
        if kind < 2 or confidence < .7:
            if history and (kind != 0 or confidence < .5 or result["choice"] != "single_tool"):
                recent = model.encoder.encode([item["content"] for item in history[-4:]])
                return model.decide(text, index, np.concatenate((query, recent)))
            return result

        # Taking a target from another turn requires stronger evidence than
        # recognizing an explicit request. A weak match cannot revive a tool.
        if (confidence < .8 or not previous or not previous.requests or index is None
                or previous.tool not in index.names):
            return limit_support(result, 0.)

        # A compatible edit needs both a complete earlier action and an
        # immediate, unambiguous change. Never infer the tool from prose.
        anchor = previous.requests[0]
        earlier = model.encoder.encode([anchor])
        group, match = self.anchor.predict(anchor, earlier[0])
        if group != kind or match < .8:
            return limit_support(result, 0.)
        prior = model.decide(anchor, index, earlier)
        # The receipt establishes which provider actually ran, even when
        # more than one provider could have fulfilled the original request.
        if prior["choice"] != "single_tool" or prior["tool"] != previous.tool:
            return limit_support(result, 0.)
        risk = max(turn["answers"][key]["probability_true"] for turn in (result, prior)
                   for key in ("multiple", "conditional", "negated", "incomplete"))
        tokens = ngrams(text)
        prohibited = model.standalone(query[0], tokens)[1]
        if sigmoid(max(model.clause_scores(tokens))) >= .05 or model.ranker.safe(text) < .05:
            return limit_support(result, 0.)
        score = float(min(confidence, match, prior["probability"], model.ranker.immediate(text),
                          1. - risk, 1. - prohibited))
        if score < .7:
            return limit_support(result, 0.)
        answers = result["answers"]
        answers["route"] = choice(ROUTES, np.array([0., 1. - score, score]))
        answers["tool"] = {"type": "candidate", "choice": previous.tool, "applicable": True,
                           "confidence": score, "match": match}
        result.update(choice="single_tool", tool=previous.tool, probability=score, tool_probability=score,
                      confidence=score, uses_previous_action=True, reference_group=group)
        return result
