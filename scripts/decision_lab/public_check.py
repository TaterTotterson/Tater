"""Independent intent classification on public utterances, without the planner or tools."""
import argparse
from collections import Counter
import json
from pathlib import Path

import numpy as np

from .composition import samples
from tater.llm.decision.intents import IntentRouter
from .massive import examples
from tater.llm.decision.model import words
from .train_intents import training
from .training_data import data, directions


def unique_examples(folder, split):
    # Some MASSIVE prompts repeat verbatim, including across splits.
    if split not in {"validation", "test"}:
        raise ValueError("Use a held-out split")
    used = {tuple(words(row[0])) for row in data()[1] + list(directions())}
    used.update(tuple(words(text)) for text, _ in training(folder))
    used.update(tuple(words(text)) for text, _ in samples())
    if split == "test":
        used.update(tuple(words(t)) for t, *_ in examples(folder, "validation"))
    for text, target, _ in examples(folder, split):
        key = tuple(words(text))
        if key and key not in used:
            used.add(key)
            yield text, target


def public_routing(catalog):
    """Topic alignment only. Public labels do not tell us if planning was needed."""
    from hydra import DECISION_ROUTER_BENCHMARK_TOOLS
    from .cases import make_case

    extra = {"personal_email_search", "personal_calendar", "weather_forecast"}
    tools = list(DECISION_ROUTER_BENCHMARK_TOOLS)
    tools.extend(item for item in json.loads(catalog.read_text()) if item["id"] in extra)
    aliases = {"device_control": "homeassistant", "music_play": "music"}
    for text, label in unique_examples(catalog.parent / "massive", "test"):
        yield label, make_case((aliases.get(label, label), text)), tools


def evaluate(root, split, rows):
    router = IntentRouter(root)
    vectors = router.encoder.encode([text for text, _ in rows], batch_size=16)
    predictions, confidence = router.classify(vectors)
    totals = Counter()
    correct = Counter()
    for (_, target), idx in zip(rows, predictions, strict=True):
        totals[target] += 1
        if router.targets[idx][0] == target:
            correct[target] += 1
    accurate = np.asarray([router.targets[i][0] == target
                           for i, (_, target) in zip(predictions, rows, strict=True)])
    thresholds = []
    for threshold in (.70, .85, .90, .95):
        selected = confidence >= threshold
        thresholds.append(dict(threshold=threshold, selected=int(selected.sum()),
                               correct=int(accurate[selected].sum())))
    return dict(split=split, backbone=str(router.params["backbone"]), count=len(rows),
                correct=int(accurate.sum()), thresholds=thresholds,
                by_label={label: [correct[label], n] for label, n in sorted(totals.items())})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, nargs="+")
    parser.add_argument("--split", choices=("validation", "test"), default="validation")
    parser.add_argument("--massive", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    folder = args.massive or args.root[0].parent / "massive"
    records = list(unique_examples(folder, args.split))
    results = [evaluate(model, args.split, records) for model in args.root]
    if args.output:
        args.output.write_text(json.dumps(results, indent=2) + "\n")
    for item in results:
        print(item["backbone"], item["correct"], "/", item["count"], item["thresholds"])
