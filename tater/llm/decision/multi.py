"""Tater's typed Hydra questions share the same message and recent-turn encoding."""
import numpy as np

from .model import Router, ngrams, normalize, softmax, words

QUESTIONS = ("context", "multiple", "conditional", "negated", "incomplete", "chat")
ROUTES = ("chat", "plan", "single_tool")


def shared_features(text, embeddings, vocabulary):
    """Recent messages are separately encoded rows of the same batch, oldest first."""
    query, previous = embeddings[0], embeddings[1:]
    lexical = np.zeros(len(vocabulary), np.float32)
    for token in ngrams(text):
        if token in vocabulary:
            lexical[vocabulary[token]] = .55
    length = np.log1p(len(words(text)))
    common = np.r_[query * 2, lexical, length * .35]
    if len(previous):
        weights = .55 ** np.arange(len(previous) - 1, -1, -1)
        history = normalize(weights @ previous)
        similarity = previous @ query
        pair = np.r_[history, similarity[-1], similarity.max(), 1., length * .55]
    else:
        pair = np.zeros(len(query) + 4)
    return common, pair


def choice(options, scores):
    i = int(np.argmax(scores))
    return {"type": "choice", "choice": options[i], "confidence": float(scores[i]),
            "probabilities": dict(zip(options, map(float, scores), strict=True))}


def match_features(ranking):
    """Scores for the best result, the runner-up, and the whole candidate set."""
    best = ranking.max()
    gap = best - np.partition(ranking, -2)[-2] if len(ranking) >= 2 else 0.
    return np.array([best, min(gap, 6.), softmax(ranking).max(), len(ranking) == 1])


class MultiRouter(Router):
    def __init__(self, root, *, accelerator=None):
        super().__init__(root, accelerator=accelerator)
        with np.load(root / "multi.npz", allow_pickle=False) as arrays:
            self.head = dict(arrays)
        if (self.head["backbone"] != self.params["backbone"]
                or tuple(self.head["questions"]) != QUESTIONS):
            raise ValueError("Incompatible Hydra question heads")
        self.question_vocab = {token: i for i, token in enumerate(self.head["vocab"])}
        width = self.params["anchors"].shape[1]
        shapes = {
            "weights": (width + len(self.question_vocab) + 1, len(QUESTIONS)),
            "bias": (len(QUESTIONS),), "context_w": (width + 4,),
            "match_w": (4,), "match_b": (),
            "gate_w": (len(QUESTIONS) + 4, len(ROUTES)), "gate_b": (len(ROUTES),),
        }
        for key, shape in shapes.items():
            value = self.head.get(key)
            if value is None or value.shape != shape or not np.isfinite(value).all():
                raise ValueError(f"Invalid or missing multi-question weights for {key}")

    def predict(self, text, entries, history=()):
        index = self.index(entries)
        recent = [item["content"] for item in history[-4:]]
        vectors = self.encoder.encode([text, *recent])
        return self.decide(text, index, vectors)

    def decide(self, text, index, vectors):
        evidence = self.score(text, vectors[0], index, len(vectors) > 1)
        return self.combine(index, vectors, text, evidence)

    def combine(self, index, vectors, text, evidence):
        initial, base, ranking, agreement = evidence
        common, pair = shared_features(text, vectors, self.question_vocab)
        logits = common @ self.head["weights"] + self.head["bias"]
        # Only the dependency question sees history. Past commands cannot select a tool.
        logits[0] += pair @ self.head["context_w"]
        flags = 1 / (1 + np.exp(-np.clip(logits, -50, 50)))
        context, multiple, conditional, negated, incomplete, _ = flags
        plan = max(context, multiple, conditional, incomplete)
        if index is None:
            route = np.array([1 - plan, plan, 0.])
            match = 0.
        else:
            quality = match_features(ranking)
            strength = quality @ self.head["match_w"] + self.head["match_b"]
            match = float(1 / (1 + np.exp(-np.clip(strength, -50, 50))))
            auxiliary = softmax(np.r_[flags, quality] @ self.head["gate_w"] + self.head["gate_b"])
            # These classifiers share an encoder and their errors can be correlated.
            route = .5 * (base + auxiliary)
            # Strong evidence of dependence, more than one task or missing
            # information sets a floor on the probability of needing a plan.
            if plan > route[1]:
                route *= (1 - plan) / (1 - route[1])
                route[1] = plan
        route_answer = choice(ROUTES, route)
        kind = route_answer["choice"]
        score = route_answer["confidence"]
        tool = ""
        tool_answer = {"type": "candidate", "choice": "none", "applicable": False}
        tool_score = score
        if kind == "single_tool":
            tool = index.names[int(ranking.argmax())]
            support = .5 * (match + softmax(ranking).max()) if len(ranking) > 1 else match
            tool_score = min(support, agreement, 1 - negated, 1 - plan)
            tool_answer = {"type": "candidate", "choice": tool, "applicable": True,
                           "confidence": float(tool_score), "match": match}
        elif kind == "chat" and index is not None:
            tool_score = min(tool_score, 1 - plan, 1 - initial[3])
        answers = {"route": route_answer, "tool": tool_answer}
        for name, value in zip(QUESTIONS, flags, strict=True):
            answers[name] = {"type": "boolean", "value": bool(value >= .5),
                             "probability_true": float(value)}
        return dict(choice=kind, probability=score, tool=tool, tool_probability=float(tool_score),
                    confidence=float(min(score, tool_score)), answers=answers)
