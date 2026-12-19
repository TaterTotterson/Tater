"""Specialized intent scores for recognized capabilities, with dynamic plugin routing."""
from hashlib import sha256
from math import fsum

import numpy as np

from .encoder import normalize
from .matching import Matcher
from .ranking import Ranker, prepare
from .model import catalog, ngrams, softmax
from .multi import MultiRouter, ROUTES, choice


def signature(name, description):
    return sha256(f"{name}\0{description}".encode()).hexdigest()


def confidence_features(scores, similarity):
    top = scores.argmax(axis=1)
    winners = scores.max(axis=1)
    gap = winners - np.partition(scores, -2, axis=1)[:, -2]
    cosine = similarity[np.arange(len(top)), top]
    return np.column_stack((winners, np.minimum(gap, 6), cosine, cosine - similarity.max(axis=1)))


def limit_support(result, ceiling):
    """Lower eligibility without changing the proposed route or selecting a tool."""
    support = float(min(result["tool_probability"], ceiling))
    result.update(tool_probability=support, confidence=min(result["probability"], support))
    if result["answers"]["tool"]["applicable"]:
        result["answers"]["tool"]["confidence"] = support
    return result


class IntentRouter(MultiRouter):
    conversation = None

    def predict(self, text, entries, history=(), previous_action=None):
        if self.conversation is not None:
            return self.conversation.predict(self, text, entries, history, previous_action)
        return super().predict(text, entries, history)

    def __init__(self, root, *, accelerator=None):
        super().__init__(root, accelerator=accelerator)
        with np.load(root / "intents.npz", allow_pickle=False) as arrays:
            self.intent = dict(arrays)
        if self.intent["backbone"] != self.params["backbone"]:
            raise ValueError("Incompatible intent model")
        self.targets = [tuple(s.split("|")) for s in self.intent["targets"]]
        self.categories = frozenset(labels[0] for labels in self.targets if labels)
        self.signatures = frozenset(self.intent["signatures"])
        width = self.params["anchors"].shape[1]
        count = len(self.targets)
        if count < 2 or len({row[0] for row in self.targets if all(row)}) != count:
            raise ValueError("Missing or duplicate intent labels")
        shapes = {
            "center": (width,), "weights": (width, count), "bias": (count,),
            "means": (count, width), "reliability": (4,), "intercept": (),
            "defer_w": (len(self.intent["vocabulary"]),), "defer_b": (),
        }
        self.gate_vocab = None
        if {"gate_vocab", "standalone_w", "standalone_b"}.intersection(self.intent):
            vocab = self.intent.get("gate_vocab")
            if vocab is None or vocab.ndim != 1 or len(set(vocab)) != len(vocab):
                raise ValueError("Invalid standalone vocabulary")
            self.gate_vocab = {g: i + width for i, g in enumerate(vocab)}
            shapes.update(standalone_w=(width + len(vocab), 4), standalone_b=(4,))
        for key, shape in shapes.items():
            value = self.intent.get(key)
            if value is None or value.shape != shape or not np.isfinite(value).all():
                raise ValueError(f"Invalid or missing intent weights for {key}")
        self.composition = dict(zip(self.intent["vocabulary"], self.intent["defer_w"], strict=True))
        self.ranker = Ranker(self.intent) if "rank4_w" in self.intent else None
        self.matcher = None
        if "support_ids" in self.intent:
            direction = self.params["direction_w"], self.params["direction_b"]
            self.matcher = Matcher(self.intent, width, direction)
            self.guard = dict(zip(self.intent["guard_vocabulary"], self.intent["guard_defer_w"], strict=True))
            if not np.isfinite(self.intent["guard_defer_w"]).all() or not np.isfinite(self.intent["guard_defer_b"]):
                raise ValueError("Invalid independent clause classifier")

    def index(self, entries):
        if self.matcher is not None and entries:
            key, cached = self._catalog
            if key == entries:
                return cached
            pairs = tuple((n, d) for n, d, *_ in entries)
            known = frozenset(n for n, d in pairs if signature(n, d) in self.signatures)
            extra = [(n, d, rest[0] if rest else ()) for n, d, *rest in entries
                     if n not in known or n not in self.matcher.positions]
            refs = self.matcher.extend(extra, self.encoder)
            positions = {n: i for i, n in enumerate(refs.ids)}
            indices = [positions[n] for n, _ in pairs]
            vectors = np.vstack((refs.vectors[indices, 0], refs.vectors[indices, 1]))
            index = catalog(self.encoder, pairs, self.params["anchors"], vectors=vectors)
            index.recognized = known
            index.references = refs
            if self.ranker is not None:
                index.metadata = prepare(refs, len(self.matcher.base.ids), self.intent)
                index.live_descriptions = {n: d for n, d, _ in extra}
            self._catalog = (entries, index)
            return index
        index = super().index(entries)
        if index is not None and index.recognized is None:
            index.recognized = frozenset(n for n, d in entries if signature(n, d) in self.signatures)
        return index

    def classify(self, vectors):
        p = self.intent
        x = normalize(vectors - p["center"])
        scores = x @ p["weights"] + p["bias"]
        features = confidence_features(scores, x @ p["means"].T)
        logits = features @ p["reliability"] + p["intercept"]
        return scores.argmax(axis=1), 1 / (1 + np.exp(-np.clip(logits, -50, 50)))

    def standalone(self, vector, tokens):
        """Score chat, prohibitions, dependent requests and complete tool requests."""
        weights = self.intent["standalone_w"]
        indices = sorted(self.gate_vocab[t] for t in tokens if t in self.gate_vocab)
        logits = 2 * vector @ weights[:len(vector)] + self.intent["standalone_b"]
        return softmax(logits + weights[indices].sum(axis=0))

    def clause_scores(self, tokens):
        compound = float(self.intent["defer_b"]) + fsum(self.composition.get(g, 0.) for g in tokens)
        guard = 0.
        if self.matcher is not None:
            guard = float(self.intent["guard_defer_b"]) + fsum(self.guard.get(g, 0.) for g in tokens)
        return compound, guard

    def match_tool(self, index, text, vector, evidence, label, target, confidence):
        """Use label-independent retrieval for new tools, with independent operation checks."""
        refs = index.references
        winner, support = self.matcher.match(refs, text, vector)
        candidate = refs.ids[winner]
        live = winner >= len(self.matcher.base.ids)
        available = candidate in index.names and (live or candidate in index.recognized)
        ordinary = index.names[evidence[2].argmax()]
        direction = evidence[3]
        # Known names must not silently substitute for unavailable operations.
        if label not in ROUTES and not target and confidence >= .7:
            return None
        if not available and support >= .7 and (not target or target == label):
            return None
        if target and target != label:
            return target, confidence
        if target and target != ordinary and ordinary not in index.recognized and direction >= .7:
            if candidate != ordinary or support < .7:
                return None
        if target and target != candidate and confidence >= .7:
            if support >= .7 or (available and support >= .3 and ordinary == candidate):
                return None
        if not available or support < .7:
            if target and confidence < .7:
                return None
            return target, confidence
        if live:
            # New definitions need corroborating description/operation evidence.
            if (ordinary != candidate or direction < .7 or
                    (label in ROUTES and confidence >= .5)):
                return None
            if candidate in index.recognized and candidate != target:
                return None
        if label == "plan" and confidence >= .5:
            return None
        return candidate, max(confidence, support) if candidate == target else support

    def ranked(self, index, text, vector, result, target, label, confidence, compound, evidence):
        p = self.ranker
        top, certainty = p.score(index, text, vector)
        candidate = index.references.ids[top]
        new = top >= len(self.matcher.base.ids)
        present = candidate in index.names and (new or candidate in index.recognized)
        nearest = index.names[evidence[2].argmax()]
        if nearest not in index.recognized:
            live = p.live_score(index, vector, evidence[2])
            old_top, old_quality = self.matcher.match(index.references, text, vector)
            concordant = index.references.ids[old_top] == nearest
            if nearest != candidate:
                if not concordant or live < .7 or evidence[3] < .7:
                    return None
                candidate, certainty, new, present = nearest, live, True, True
            elif live < .5 and old_quality < .5:
                return None
            elif concordant:
                certainty = max(certainty, live)
        confirmed = False
        if new:
            if nearest != candidate or evidence[3] < .7 or (label in ROUTES and confidence >= .7):
                return None
        else:
            second, support = p.confirm(vector)
            confirmed = top == second and support >= .7
            if label in ROUTES and not target:
                return None
            if confirmed:
                certainty = max(certainty, support)
            if not present and certainty >= .7:
                return limit_support(result, 0.)
        if not present or certainty < .7:
            return None
        # Never promote a potentially different operation solely because a
        # competing provider is disabled or the request was phrased as a question.
        if not target and label not in ROUTES and confidence >= .7:
            return limit_support(result, 0.)
        if not new and target and target != candidate and confidence >= .9:
            return limit_support(result, 0.)
        chat, prohibited, dependent, _ = self.standalone(vector, ngrams(text))
        safe = p.safe(text)
        answers = result["answers"]
        flags = {key: a["probability_true"] for key, a in answers.items() if a["type"] == "boolean"}
        risk = max(compound, flags["context"], flags["incomplete"], prohibited)
        if (max(flags["negated"], flags["conditional"]) >= .7
                or risk >= .5 or safe < .7 or (flags["multiple"] >= .7 and dependent >= .3)):
            return None
        corroborated = new or confirmed
        if dependent >= .5 and (not corroborated or safe < .95 or dependent >= .7 or flags["incomplete"] >= .1):
            return None
        if chat >= .5 and not corroborated:
            return None
        if not new and target == candidate and confidence < .7 and not confirmed:
            old_top, old_quality = self.matcher.match(index.references, text, vector)
            if old_top != top or old_quality < .5:
                return None
        score = float(min(certainty, safe, 1. - risk))
        answers["route"] = choice(ROUTES, np.array([0., 1. - score, score]))
        answers["tool"] = {"type": "candidate", "choice": candidate, "applicable": True,
                           "confidence": score, "match": certainty}
        result.update(choice="single_tool", probability=score, confidence=score,
                      tool=candidate, tool_probability=score)
        return result

    def combine(self, index, vectors, text, evidence):
        result = self._propose(index, vectors, text, evidence)
        # Apply the operation test to every path, including the older routing
        # head. A strong topic match alone cannot distinguish a request for
        # information from a request to change it when only one tool exists.
        if (self.ranker is None or index is None or not index.live_descriptions
                or result["confidence"] < .7 or result["choice"] == "plan"):
            return result
        nearest = index.names[evidence[2].argmax()]
        if nearest in index.live_descriptions and result["tool"] != nearest:
            # A specialist may be relevant but unable to do the requested
            # operation. Don't default to chat or a generalist when both the
            # active and full indexes independently point to that specialist.
            rival, _ = self.matcher.match(index.references, text, vectors[0])
            if index.references.ids[rival] == nearest:
                return limit_support(result, 0.)
        if result["tool"] and result["tool"] not in index.recognized:
            start = len(self.matcher.base.ids)
            position = index.references.ids.index(result["tool"], start)
            action = index.metadata[1][position]
            request = np.tanh(.5 * (vectors[0] @ self.intent["op_w"] + self.intent["op_b"]))
            requested = self.ranker.direction(text, request, .6)
            offered = self.ranker.direction(index.live_descriptions[result["tool"]], action, .2)
            if not requested or requested != offered:
                return limit_support(result, 0.)
        return result

    def _propose(self, index, vectors, text, evidence):
        result = super().combine(index, vectors, text, evidence)
        if index is None:
            return result
        prediction, confidence = self.classify(vectors[:1])
        labels = self.targets[prediction[0]]
        confidence = float(confidence[0])
        answers = result["answers"]
        initial = evidence[0]
        # Summing float32 weights in set iteration order can move a borderline
        # result between processes. Use a stable, high-precision accumulator.
        tokens = ngrams(text)
        lexical, guard = self.clause_scores(tokens)
        compound = float(1 / (1 + np.exp(-np.clip(lexical, -50, 50))))
        context = max(answers[key]["probability_true"] for key in
                      ("multiple", "context", "conditional", "incomplete"))
        negated = answers["negated"]["probability_true"]
        route = np.array([answers["route"]["probabilities"][kind] for kind in ROUTES])
        target = next((t for t in labels if t in index.recognized), "")
        if self.gate_vocab is not None:
            if target != labels[0] and target in self.categories:
                return limit_support(result, 0.)
            if self.matcher is not None:
                if self.ranker is not None and self.ranker.immediate(text) < .7:
                    return limit_support(result, 0.)
                if guard >= 0:
                    if self.ranker is None or self.ranker.safe(text) < .95 or compound >= .1:
                        return limit_support(result, 0.)
                if self.ranker is not None and (not target or target == labels[0]):
                    ranked = self.ranked(index, text, vectors[0], result, target, labels[0], confidence, compound, evidence)
                    if ranked is not None:
                        return ranked
                resolved = self.match_tool(index, text, vectors[0], evidence, labels[0], target, confidence)
                if resolved is None:
                    return limit_support(result, 0.)
                target, confidence = resolved
            chat, prohibited, dependent, complete = self.standalone(vectors[0], tokens)
            risk = max(compound, context)
            warning = max(risk, negated)
            # Keep context and missing details as independent vetoes. Weak
            # clause predictions (e.g. "one minute and ten seconds") require
            # corroboration from the new whole-request classifier.
            context = max(answers["context"]["probability_true"], answers["incomplete"]["probability_true"],
                          prohibited, dependent, float(np.sqrt(dependent * risk)))
            if warning >= .7 or compound >= .5:
                context = max(context, warning)
            if context < .5:
                if target and min(confidence, complete) >= .7:
                    score = float(min(confidence, complete, 1 - context))
                    answers["route"] = choice(ROUTES, np.array([0., 1 - score, score]))
                    answers["tool"] = {"type": "candidate", "choice": target, "applicable": True,
                                       "confidence": score, "match": confidence}
                    answers["negated"] = {"type": "boolean", "value": False,
                                          "probability_true": float(prohibited)}
                    result.update(choice="single_tool", probability=score, confidence=score,
                                  tool=target, tool_probability=score)
                    return result
                if index.recognized and labels[0] == "chat" and chat >= .5 and result["choice"] == "chat":
                    score = float(min((chat + result["probability"]) / 2, 1 - context))
                    answers["route"] = choice(ROUTES, np.array([score, 1 - score, 0.]))
                    answers["tool"] = {"type": "candidate", "choice": "none", "applicable": False}
                    answers["chat"] = {"type": "boolean", "value": True, "probability_true": float(chat)}
                    result.update(choice="chat", probability=score, confidence=score,
                                  tool="", tool_probability=score)
                    return result
                # A weak known intent can't be promoted just because a competing
                # tool is missing. Unknown plugins still use description ranking.
                if chat >= .5 and (target or result["choice"] == "single_tool"):
                    return limit_support(result, 0.)
                if (target and confidence < .5) or (not target and labels[0] not in ROUTES and confidence >= .7):
                    return limit_support(result, 0.)
            context = max(context, risk)
        # An intent is evidence of the topic, not permission to skip a condition,
        # correction, missing argument or a request to avoid an action.
        if target or labels[0] == "plan":
            # Require support from both turn classifiers before overriding a
            # complete request. The independent clause check can still veto it.
            context = max(context, np.sqrt((initial[1] + initial[2]) * route[1]))
        context = float(max(context, compound))
        if context >= .5:
            score = float(max(context, route[1]))
            route = np.array([0., 1., 0.]) if score == 1 else route * ((1 - score) / (1 - route[1]))
            route[1] = score
            answers["route"] = choice(ROUTES, route)
            answers["tool"] = {"type": "candidate", "choice": "none", "applicable": False}
            result.update(choice="plan", probability=score, confidence=score, tool="", tool_probability=score)
            return result
        if negated >= .5:
            return limit_support(result, 0.) if target else result
        if not index.recognized:
            return result
        if not target and labels[0] not in ROUTES and confidence >= .5 and result["tool"] in index.recognized:
            # A recognized intent is unavailable. A similar tool cannot silently replace it.
            return limit_support(result, 0.)
        if target:
            evidence = np.array([0., 0., 1.])
        elif labels[0] == "chat" and result["choice"] == "chat":
            evidence = np.array([1., 0., 0.])
        else:
            return result
        blend = (1 - confidence) * route + confidence * evidence
        if blend[1] < context:
            blend *= (1 - context) / (1 - blend[1])
            blend[1] = context
        answer = choice(ROUTES, blend)
        kind, score = answer["choice"], answer["confidence"]
        if kind == "single_tool" and confidence >= .4:
            if result["tool"] == target:
                support = max(result["tool_probability"], confidence)
            else:
                support = confidence
            tool_score = min(support, 1 - context, 1 - negated)
            answers["tool"] = {"type": "candidate", "choice": target, "applicable": True,
                               "confidence": tool_score, "match": confidence}
        elif kind == "chat" and labels[0] == "chat":
            tool_score = min(score, 1 - context)
        else:
            return result
        answers["route"] = answer
        result.update(choice=kind, probability=score, tool=target, tool_probability=tool_score,
                      confidence=min(score, tool_score))
        return result
