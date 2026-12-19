"""Train a shared request–capability scorer using variable amounts of tool metadata."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import random
import shutil

import numpy as np
from sklearn.linear_model import LogisticRegression
from threadpoolctl import threadpool_limits

from tater.llm.decision.matching import MAX_EXAMPLES, References, evidence, scores
from tater.llm.decision.model import normalize, words
from .train_intents import embed, fit_composition
from .train_shortcuts import classifier, corpus, eligibility, extra_records, tool_seeds


def examples(catalog):
    rows = json.loads(Path(__file__).with_name("support_examples.json").read_text())
    if set(rows) != {t["id"] for t in catalog}:
        raise ValueError("Support examples and training inventory differ")
    result = defaultdict(list)
    for text, name in tool_seeds(catalog):
        result[name].append(text)
    for name in rows:
        result[name] = list(dict.fromkeys(result[name] + rows[name]))[:MAX_EXAMPLES]
    return result


class Cached:
    def __init__(self, texts, vectors):
        self.rows = dict(zip(texts, vectors, strict=True))

    def encode(self, texts):
        return np.stack([self.rows[q] for q in texts])


def operations():
    """Hold the subject fixed and vary the operation, including read vs change."""
    nouns = ("charging station", "greenhouse vent", "mailroom lock", "projector", "dining room curtain",
             "circular saw", "remote workstation", "sound system", "printer", "wind turbine", "grain silo",
             "valve", "hydrant", "desk lamp", "forklift", "baggage carousel", "robot arm", "exhaust fan",
             "pump", "rotary stage", "overhead light", "sign", "outdoor speaker", "dehumidifier")
    rng = random.Random(927)
    for i, noun in enumerate(nouns):
        for direction, (description, samples) in enumerate([
            ("Read the current state of the {}", [
                "Is the {} on", "How fast is the {} going", "Check the {} for me",
                "Tell me whether the {} is working", "What is the current {} setting",
                "Has the {} stopped", "Display the {} status", "Give me a report on the {}",
                "Inspect the {} without changing it", "What's the {} level right now"]),
            ("Adjust the {} setting", [
                "Start up the {}", "Get the {} going", "Change the {} level to 15",
                "Could you raise the {} a bit", "Switch off the {}", "Activate my {}",
                "Please set the {} to eighty percent", "Turn the {} down",
                "Make the {} run faster", "Disable the {}"]),
        ]):
            yield f"module_{i*2+direction}", description.format(noun), [t.format(noun) for t in rng.sample(samples, 8)]


def pairs(rows, cache, direction):
    # Vary the number of examples independently by tool. Every scored
    # query is excluded from its reference set, including lexical features.
    rng = np.random.default_rng(549)
    for fold in range(3):
        held, others = [], []
        for i, (key, desc, samples) in enumerate(rows):
            held.extend((i, q) for n, q in enumerate(samples) if n % 3 == fold)
            others.append((key, desc, [q for n, q in enumerate(samples) if n % 3 != fold]))
        budgets = rng.permutation(len(rows)) % 3
        for offset in range(3):
            refs = References.build([(key, desc, samples[:(0, 3, MAX_EXAMPLES)[(n + offset) % 3]])
                                     for n, (key, desc, samples) in zip(budgets, others)], cache)
            refs.set_direction(*direction)
            for i, q in held:
                yield i, refs.features(q, cache.rows[q])


def train_matcher(rows, cache, direction):
    # Coefficients don't refer to particular tool IDs. Rank against
    # plausible competitors rather than an ocean of easy negatives.
    data = list(pairs(rows + list(operations()), cache, direction))
    fit, calibration = [], []
    for n, (i, features) in enumerate(data):
        if i % 5 == 0:
            calibration.append((i, features))
            continue
        rival = features[:, :4].mean(axis=1)
        rival[i] = -np.inf
        fit.append(features[[i, *np.argsort(-rival)[:9]]])
    y = np.tile([1] + [0] * 9, len(fit))
    rank = LogisticRegression(C=5, max_iter=400, class_weight="balanced").fit(np.vstack(fit), y).coef_[0]
    values, labels = [], []
    for n, (i, features) in enumerate(calibration):
        logits = scores(features, rank)
        top, context = evidence(features, logits)
        values.append(context)
        labels.append(top == i)
        if n % 4 == 0:
            # The requested tool is unavailable. A near match is incorrect.
            logits[i] = -np.inf
            values.append(evidence(features, logits)[1])
            labels.append(False)
    quality = LogisticRegression(C=3, max_iter=400).fit(values, labels)
    refs = References.build(rows, cache)
    return dict(support_ids=refs.ids, support_count=refs.counts,
                support_vec=refs.vectors.astype(np.float16),
                support_words=["\n".join(sorted(tokens)) for tokens in refs.vocabulary],
                support_rank=rank, support_quality=quality.coef_[0], support_bias=quality.intercept_[0])


def gate_examples(rows, original):
    seen = {tuple(words(t)) for t, *_ in original}
    for key, _, samples in rows:
        for text in samples:
            normalized = tuple(words(text))
            if normalized not in seen:
                seen.add(normalized)
                yield text, key, "tool"


def cautions(synthetic):
    """Contrast the same vocabulary used in instructions, denials and dependent turns."""
    rng = random.Random(925)
    for query, _, _ in rng.sample(synthetic, min(len(synthetic), 620)):
        for phrases, label in [
            (("I told you not to", "you must not", "do not actually", "I never asked to",
              "I won't let you", "I said not to", "don't try to", "you're not supposed to"), "negated"),
            (("explain how I can", "could you show me how to", "show me how we could",
              "teach me how to", "what if I wanted to", "why would I", "quote the words"), "plan"),
        ]:
            yield f"{rng.choice(phrases)} {query}", None, label
        yield f"{query} " + rng.choice(("if you're able to reach him", "only if the shed is closed",
            "after I finish work", "if nobody is home", "as soon as I get back", "unless it rains",
            "then check the forecast", "and start my playlist", "when I say go")), None, "plan"


def fit_details(source, destination):
    from .train_details import fit
    requirements, messages = [], []
    for subject in ("pool pump", "fan", "console", "front screen", "fountain", "valve", "motor", "monitor"):
        for operation in ("Set", "Adjust", "Change"):
            for noun in ("speed", "color saturation", "flow", "output", "power"):
                base = f"{operation} the {subject} {noun}"
                requirements.append((base, ()))
                for spec in ("given", "specified", "chosen"):
                    requirements.append((f"{base} to a {spec} percentage", ("quantity",)))
    for action in ("Announce", "Broadcast", "Make an announcement", "Send a message", "Post"):
        for group in ("all users", "my team", "the engineers", "both rooms", "the group", "the office"):
            stem = f"{action} to {group}"
            messages.append((stem, ()))
            for body in ("we are ready", "I will return soon", "it's getting late", "we're arriving at four",
                         "today is a holiday", "the doors are open", "they are at the station"):
                messages.append((f"{stem} that {body}", ("content",)))
                messages.append((f"{stem} saying {body}", ("content",)))
    path = destination / "details.npz"
    fit(path, additional=(requirements, messages))
    with np.load(source / "details.npz", allow_pickle=False) as old, np.load(path, allow_pickle=False) as new:
        parameters = dict(new)
        parameters.update({key: old[key] for key in old if key.startswith("omission_")})
    np.savez_compressed(path, **parameters)


@threadpool_limits.wrap(limits=3)
def train(lab, source, destination, catalog):
    from hydra import _short_text
    data = examples(catalog)
    rows = [(t["id"], _short_text(t["description"], limit=96), data[t["id"]]) for t in catalog]
    records = corpus(catalog, lab / "massive")
    extra = list(extra_records(records, catalog))
    synthetic = list(gate_examples(rows, records + extra))
    extra += synthetic
    extra.extend((q, None, "tool") for _, _, samples in operations() for q in samples)
    extra += list(cautions(synthetic))
    contrasts = [(text, False) for text, _, _ in synthetic]
    rng = random.Random(312)
    for text, _, _ in rng.sample(synthetic, 480):
        for condition in ("if someone is waiting", "if the window is open", "unless I say otherwise"):
            contrasts.append((text + " " + condition, True))
    for _, _, samples in operations():
        contrasts.extend((text, False) for text in samples)
    contrasts.extend((text, True) for text, _, _ in cautions(synthetic))
    composition = fit_composition(contrasts)
    texts = list(dict.fromkeys([t for t, _, _ in extra] +
                 [item for key, desc, samples in rows + list(operations()) for item in [desc, key.replace("_", " "), *samples]]))
    destination.mkdir(parents=True, exist_ok=True)
    fit_details(source, destination)
    for backbone in ("bge", "minilm"):
        print("Embedding", backbone, len(texts), flush=True)
        root = destination / backbone
        base = source / backbone
        root.mkdir(exist_ok=True)
        shutil.copytree(base / "onnx", root / "onnx", dirs_exist_ok=True)
        for name in ("tokenizer.json", "router.npz", "multi.npz"):
            shutil.copyfile(base / name, root / name)
        cache = Cached(texts, embed(root, backbone, texts))
        vectors = embed(base, backbone, [t for t, _, _ in records])
        with np.load(base / "intents.npz", allow_pickle=False) as original:
            params = dict(original)
        # Keep the original clause detector as an independent veto.
        for key in ("vocabulary", "defer_w", "defer_b"):
            params["guard_" + key] = params[key]
        params.update(composition)
        params.update(eligibility(np.vstack((vectors, cache.encode([t for t, _, _ in extra]))), records + extra))
        # Update the specialist only on the original labeled turns and new positives.
        train = records + synthetic
        indices = [i for i, (_, intent, _) in enumerate(train) if intent]
        names, y = np.unique([train[i][1] for i in indices], return_inverse=True)
        if list(names) != [s.split("|")[0] for s in params["targets"]]:
            raise ValueError("Labels changed from the base classifier")
        labeled = np.vstack((vectors, cache.encode([t for t, _, _ in synthetic])))[indices]
        params["center"] = labeled.mean(axis=0)
        params.update(classifier(normalize(labeled - params["center"]), y))
        with np.load(root / "router.npz", allow_pickle=False) as router:
            direction = router["direction_w"], router["direction_b"]
        params.update(train_matcher(rows, cache, direction))
        np.savez_compressed(root / "intents.npz", **params)
        print("Fitted", backbone, len(records) + len(extra), "turns", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("lab", "source", "destination", "catalog"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if args.source.resolve() == args.destination.resolve():
        parser.error("Use a separate output directory for the candidate")
    train(args.lab, args.source, args.destination, json.loads(args.catalog.read_text()))
