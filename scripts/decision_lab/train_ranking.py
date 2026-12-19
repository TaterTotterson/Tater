"""Train v4 against a frozen v3 using held-out requests and unseen operation pairs."""
import argparse
from collections import Counter
import json
from pathlib import Path
import shutil

import numpy as np
from scipy.sparse import csr_matrix
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import GroupKFold
from threadpoolctl import threadpool_limits

from tater.llm.decision.matching import Matcher, References
from tater.llm.decision.model import ngrams
from tater.llm.decision.ranking import openings, prepare, pair_matrix, quality, tokens
from .train_forms import train_forms
from .multi_data import turns
from .operation_data import families, safety_pairs
from .train_intents import embed
from .train_matching import Cached, examples, operations
from .train_shortcuts import variations
from .training_data import directions


def samples(catalog):
    supplemental = json.loads(Path(__file__).with_name("additional_queries.json").read_text())
    if {t["id"] for t in catalog} != set(supplemental):
        raise ValueError("Training snapshot differs from supplemental corpus")
    return supplemental


def effect_examples():
    yield from directions()
    for i, (_, desc, phrases) in enumerate(operations()):
        yield desc, i % 2
        for text in phrases:
            yield text, i % 2
    for _, desc, phrases, mode in families():
        yield desc, mode
        for text in phrases:
            yield text, mode


def learn_openings():
    """Estimate operation polarity from short phrases, with additive smoothing."""
    items = list(effect_examples())
    # Add a short-phrase prior for simple verbs and phrasal verbs.
    for mode, phrases in enumerate((
        "look up|check on|track|view|where|when|how|has|is|find|tell me about|show|what|any|are|"
        "inspect|fetch|search|look for|do we have|list|read|how many|which|give me the status|"
        "report|display|retrieve|describe|review|count|measure|query|show me|tell me whether|verify",
        "take out|check out|sign up|turn on|turn off|set up|sign in|log out|drop off|pick up|"
        "put on|open|close|raise|lower|create|save|delete|submit|cancel|disable|post|add|make|reserve|"
        "start|send|schedule|activate|clear|update|adjust|modify|set|remove|dispense|run|change|"
        "increase|decrease|lock|unlock|book|switch|measure out|record|load|apply|install|bring up",
    )):
        items.extend((phrase, mode) for phrase in phrases.split("|") for _ in range(15))
    counts = Counter()
    for text, mode in items:
        for key in openings(text):
            counts[key, int(mode)] += 1
    evidence = {}
    for key in sorted({k for k, _ in counts}):
        reads, changes = counts[key, 0], counts[key, 1]
        if reads + changes >= 8:
            evidence[key] = (changes - reads) / (changes + reads + 2.)
    return dict(openings=np.asarray(list(evidence)), opening_effect=np.asarray(list(evidence.values())))


def safety(queries, catalog):
    """Learn to defer multi-step, hypothetical and incomplete requests independently of ranking."""
    positive = [q for items in queries.values() for q in items]
    positive.extend(q for items in examples(catalog).values() for q in items)
    positive.extend(q for _, _, items, _ in families() for q in items)
    labels = {q: 1 for q in positive}
    labels.update((q, 0) for q in safety_pairs(positive))
    for turn in turns():
        if turn.route == "single_tool":
            labels[turn.text] = 1
        elif set(turn.tags).intersection({"conditional", "multiple", "negated", "context"}):
            labels[turn.text] = 0
    for text, target in variations():
        labels[text] = int(target not in ("negated", "plan", "chat"))
    # Contrast the same command with a delayed or hypothetical version.
    for i, q in enumerate(positive):
        labels[("what would it mean to ", "please describe how to ", "what is the meaning of ",
                "what would happen if we ", "tell me how somebody would ", "define the phrase ",
                "show me how I could ", "what does it actually mean to ")[i % 8] + q] = 0
        labels[q + " " + ("in fifteen minutes", "in three hours", "in 9 minutes", "later this evening",
                           "in half an hour", "once I say yes", "if the room is dark",
                           "if the garage is empty", "if you can see them", "if I need it")[i % 10]] = 0
    tokens = [ngrams(text) for text in labels]
    counts = Counter(term for row in tokens for term in row)
    vocab = {g: i for i, g in enumerate(sorted(k for k, n in counts.items() if n >= 6))}
    rows, cols = zip(*((i, vocab[g]) for i, row in enumerate(tokens) for g in row if g in vocab))
    x = csr_matrix((np.ones(len(rows)), (rows, cols)), shape=(len(labels), len(vocab)))
    model = LogisticRegression(C=3, max_iter=500, class_weight="balanced",
                               solver="liblinear", l1_ratio=1., random_state=732).fit(x, list(labels.values()))
    print("Safety", len(labels), "turns", len(vocab), "terms", flush=True)
    return dict(safety_vocab=list(vocab), safety_w=model.coef_[0], safety_b=model.intercept_[0])


def combine_references(base, extra, direction):
    combined = References(base.ids + extra.ids, np.concatenate((base.vectors, extra.vectors)),
                          np.r_[base.counts, extra.counts], base.vocabulary + extra.vocabulary)
    combined.set_direction(*direction)
    return combined


def build_index(names, samples):
    """Measure how strongly a term distinguishes its capability from the rest."""
    counts = [Counter(word for text in samples[key] for word in tokens(text)) for key in names]
    common = Counter()
    for count in counts:
        common.update(count)
    vocab = {word: i for i, word in enumerate(sorted(k for k, v in common.items() if v >= 2))}
    matrix = np.zeros((len(vocab), len(names)), np.float32)
    for i, count in enumerate(counts):
        for token, n in count.items():
            if token in vocab:
                matrix[vocab[token], i] = n
    inverse = np.log((len(names) + 1) / (1 + (matrix > 0).sum(axis=1)))
    weights = inverse[:, None] * np.sqrt(matrix / (matrix.sum(axis=1)[:, None] + 2))
    return dict(zip(vocab, weights.astype(np.float32)))


def training_rows(params, direction, cache, queries, seeds):
    """One true match and the most plausible competitors for every request."""
    base = Matcher(params, len(params["center"]), direction).base
    simple = prepare(base, len(base.ids), params)
    def lexicon(fold):
        return build_index(base.ids, {name: seeds[name] + [q for i, q in enumerate(queries[name]) if i % 4 != fold]
                                      for name in base.ids})

    for fold in range(4):
        lex = lexicon(fold)
        for idx, name in enumerate(base.ids):
            for q in queries[name][fold::4]:
                yield idx, idx, pair_matrix(base, simple, params, q, cache.rows[q], lex)
    lex = lexicon(-1)
    params.update(terms=list(lex), lexical=np.stack(list(lex.values())))
    # Place several pairs of new, unfamiliar capabilities in an established
    # installation at once. Some have example queries, others only descriptions.
    domains = list(families())
    for pos in range(0, len(domains), 12):
        group = domains[pos:pos+12]
        for budget in (0, 2):
            extra = References.build([(key, desc, items[:budget]) for key, desc, items, _ in group], cache)
            refs = combine_references(base, extra, direction)
            metadata = prepare(refs, len(base.ids), params)
            for i, (_, _, items, _) in enumerate(group):
                for q in items[2:]:
                    yield len(base.ids) + pos + i // 2, len(base.ids) + i, pair_matrix(refs, metadata, params, q, cache.rows[q], lex)


def open_training(params, router, cache, queries, catalog):
    """Simulate installation, removal and competition with the closest live definition."""
    from tater.llm.decision.model import Catalog, pair_features, normalize, words
    from tater.llm.decision.ranking import open_features

    direction = router["direction_w"], router["direction_b"]
    base = Matcher(params, len(params["center"]), direction).base
    by_name = {t["id"]: t["description"] for t in catalog}
    desc = base.vectors[:, 0]
    names = base.vectors[:, 1]
    tokens = [set(words(by_name[k] + " " + k.replace("_", " "))) for k in base.ids]
    subjects = list(families())
    desc = np.vstack((desc, cache.encode([row[1] for row in subjects])))
    names = np.vstack((names, cache.encode([row[0].replace("_", " ") for row in subjects])))
    tokens += [set(words(row[1])) for row in subjects]
    transfer = normalize(desc + .45 * names) @ router["anchors"].T
    ignored = set(router["ignored"])
    rng = np.random.default_rng(256)
    dataset = [(i, q) for i, name in enumerate(base.ids) for q in queries[name]]
    dataset.extend((len(base.ids) + i, q) for i, (_, _, phrases, _) in enumerate(subjects) for q in phrases)
    index = Catalog((), desc, names, tokens, transfer)
    xs, ys = [], []
    for pos, (i, text) in enumerate(dataset):
        vec = cache.rows[text]
        raw = pair_features(text, vec, index, router["prototypes"], ignored)
        scores = raw @ router["rank_w"] + router["rank_b"]
        # The closest rival is retained even in sparse installations.
        rivals = np.argsort(-scores)
        closest = next(j for j in rivals if j != i)
        allowed = rng.choice(len(desc), (5, 16, 67)[pos % 3], replace=False)
        candidates = np.unique(np.r_[allowed, i, closest])
        for active in (candidates, candidates[candidates != i]):
            subset = scores[active]
            target = active[subset.argmax()] == i
            xs.append(open_features(vec, desc[active], names[active], params, direction, subset))
            ys.append(target)
    model = LogisticRegression(C=5, max_iter=1000).fit(xs, ys)
    return dict(open_w=model.coef_[0], open_b=model.intercept_[0])


def fit_rank(rows):
    # Use the ten hardest negatives from independent semantic, action and keyword evidence.
    retained = []
    for _, idx, matrix in rows:
        score = matrix[:, :4].max(axis=1) + .15 * matrix[:, 4] + .02 * matrix[:, 13]
        score[idx] = -np.inf
        retained.append(matrix[[idx, *np.argsort(-score)[:10]]])
    return np.stack(retained)


def nearby_capabilities():
    """Balance closely related operations while varying the rest of the wording."""
    for subject in ("shops", "retailers", "restaurants", "businesses", "markets", "stores", "merchants"):
        for period in ("this quarter", "recently", "last year"):
            yield "personal_spending", f"Rank the {subject} by money spent {period}"
            yield "personal_spending", f"What {subject} got the largest share of my money {period}"
            yield "personal_spending", f"My biggest purchases were at which {subject} {period}"
            yield "personal_spending", f"Where did I spend more cash among these {subject} {period}"
            yield "personal_favorite_places", f"Rank the {subject} by visit frequency {period}"
            yield "personal_favorite_places", f"What {subject} do I keep going back to {period}"
            yield "personal_favorite_places", f"Which {subject} did I visit many times {period}"
            yield "personal_favorite_places", f"My regular {subject} based on visits {period}"
    for subject in ("new job", "concert", "membership", "conference", "recent order", "application"):
        yield "personal_actions", f"Which messages about the {subject} require an answer"
        yield "personal_actions", f"Who is waiting for a reply about my {subject}"
        yield "personal_email_search", f"Look in my inbox for mail related to my {subject}"
        yield "personal_email_search", f"Track down a message regarding my {subject}"
        yield "personal_email_summarize", f"Summarize the emails about my {subject}"
        yield "personal_email_summarize", f"Give me a recap of my {subject} email conversation"
    for topic in ("guitar", "childhood nickname", "favorite poet", "car", "hair color", "shoe size"):
        yield "memory_add", f"Remember that my {topic} is private"
        yield "memory_add", f"Save the fact that I prefer not to discuss my {topic}"
        yield "memory_recall", f"What did you learn about my {topic}"
        yield "memory_recall", f"Look up the saved information on my {topic}"
        yield "memory_remove", f"Delete what you remember about my {topic}"
        yield "memory_remove", f"Clear the memory entry about my {topic}"
    for subject in ("a lighthouse", "three deer", "a sailboat", "a distant castle", "a bowl of fruit"):
        for service, generation, edit in (("Tater", "tater_generate_image", "tater_edit_image"),
                                          ("ComfyUI", "comfyui_image_plugin", "comfyui_image_edit")):
            yield generation, f"Use {service} to illustrate {subject}"
            yield generation, f"Create a new painting of {subject} through {service}"
            yield edit, f"Put {subject} in the uploaded picture with {service}"
            yield edit, f"Use {service} to change the background of my picture to {subject}"
    for noun in ("kitchen", "studio", "office", "lounge", "attic"):
        for category in ("temperature", "humidity", "illuminance", "motion"):
            yield f"{category}_status", f"Check my {noun} {category} reading"
            yield f"{category}_status", f"What does the {category} sensor in the {noun} report"


def confirm(params, cache, queries):
    """Independent capability classifier fitted only on the supplemental queries."""
    from .train_shortcuts import classifier
    from tater.llm.decision.encoder import normalize
    ids = params["support_ids"]
    rows = [(query, i) for i, name in enumerate(ids) for query in queries[name]]
    lookup = {name: i for i, name in enumerate(ids)}
    rows.extend((text, lookup[name]) for name, text in nearby_capabilities())
    x = cache.encode([text for text, _ in rows])
    center = x.mean(axis=0)
    params = classifier(normalize(x - center), np.array([i for _, i in rows]))
    return {"confirm_" + k: v for k, v in dict(params, center=center).items()}


def learn(params, direction, cache, queries, seeds):
    x, y = zip(*effect_examples())
    model = LogisticRegression(C=35, max_iter=1500).fit(cache.encode(x), y)
    params.update(op_w=model.coef_[0], op_b=model.intercept_[0])
    rows = list(training_rows(params, direction, cache, queries, seeds))
    groups = np.array([idx for idx, _, _ in rows])
    data = fit_rank(rows)

    def rank(batch):
        labels = np.zeros(batch.shape[:2])
        labels[:, 0] = 1
        model = LogisticRegression(C=5, max_iter=1500, class_weight="balanced")
        model.fit(batch.reshape(-1, batch.shape[-1]), labels.ravel())
        return model.coef_[0]

    calibration, correct = [], []
    # Never calibrate using a classifier that trained on that capability.
    for train, held in GroupKFold(5).split(data, groups=groups):
        weights = rank(data[train])
        for i in held:
            features = data[i]
            scores = features @ weights
            first, row = quality(features, scores)
            calibration.append(row)
            correct.append(first == 0)
            if i % 3 == 0:
                # Hide the target at calibration time to detect weak substitutes.
                calibration.append(quality(features[1:], scores[1:])[1])
                correct.append(False)
    reliability = LogisticRegression(C=2, max_iter=1500).fit(calibration, correct)
    print("Ranking", len(rows), "queries", round(sum(correct)/len(rows), 4), "out-of-fold", flush=True)
    return dict(rank4_w=rank(data), quality_w=reliability.coef_[0], quality_b=reliability.intercept_[0])


@threadpool_limits.wrap(limits=3)
def train(source, destination, catalog):
    queries = samples(catalog)
    safe = safety(queries, catalog)
    safe.update(learn_openings())
    safe.update(train_forms(queries, catalog))
    texts = [text for text, _ in effect_examples()]
    texts.extend(key.replace("_", " ") for key, *_ in families())
    texts.extend(q for items in queries.values() for q in items)
    texts.extend(text for _, text in nearby_capabilities())
    texts = list(dict.fromkeys(texts))
    destination.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source / "details.npz", destination / "details.npz")
    for backbone in ("bge", "minilm"):
        root = destination / backbone
        base = source / backbone
        root.mkdir(exist_ok=True)
        shutil.copytree(base / "onnx", root / "onnx", dirs_exist_ok=True)
        for name in ("tokenizer.json", "router.npz", "multi.npz"):
            shutil.copyfile(base / name, root / name)
        print("Embedding", backbone, len(texts), flush=True)
        cache = Cached(texts, embed(root, backbone, texts))
        with np.load(base / "intents.npz", allow_pickle=False) as original:
            params = dict(original)
        with np.load(base / "router.npz", allow_pickle=False) as router:
            direction = router["direction_w"], router["direction_b"]
        params.update(confirm(params, cache, queries))
        params.update(learn(params, direction, cache, queries, examples(catalog)))
        with np.load(base / "router.npz", allow_pickle=False) as router:
            params.update(open_training(params, dict(router), cache, queries, catalog))
        np.savez_compressed(root / "intents.npz", **params, **safe)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("source", "destination", "catalog"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    if args.source.resolve() == args.destination.resolve():
        parser.error("Choose a separate folder for the candidate")
    train(args.source, args.destination, json.loads(args.catalog.read_text()))
