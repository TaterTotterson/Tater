"""Fit a catalog-aware intent model and a separate standalone-request classifier."""
import argparse
from collections import Counter
import json
from pathlib import Path
import random
import re
import shutil

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold
from threadpoolctl import threadpool_limits

from tater.llm.decision.intents import confidence_features, signature
from tater.llm.decision.model import ngrams, normalize, words
from .intent_data import ALTERNATIVES
from .multi_data import turns
from .train_intents import embed, fit_classifier, prototypes, training

# These forms are only used to generate training data. The running app does not
# depend on specific verbs, room names, device patterns or a list of commands.
def tool_seeds(catalog):
    raw = Path(__file__).with_name("tool_requests.txt").read_text()
    rows = {name: items for name, *items in (line.split("|") for line in raw.splitlines())}
    ids = {t["id"] for t in catalog}
    if ids != rows.keys() or len(ids) != len(catalog):
        raise ValueError(f"Check manifest/training coverage: {sorted(ids ^ rows.keys())}")
    for tool in catalog:
        name = tool["id"]
        for text in rows[name]:
            yield text, name
        # Include actual public utterance examples, never schema placeholders.
        try:
            usage = json.loads(tool["usage"])["arguments"]
        except (ValueError, KeyError, TypeError):
            continue
        for field in ("request", "query"):
            example = usage.get(field)
            if (isinstance(example, str) and 4 <= len(words(example)) <= 24
                    and not re.search(r"[<>{}|]|\bONE\b", example)):
                yield example, name


def commands(catalog):
    rng = random.Random(831)
    for text, label in tool_seeds(catalog):
        yield text, label
        for prefix in rng.sample(["Could you ", "Hey Tater ", "Please ", "Tater can you ", "I need you to "], 2):
            yield prefix + text, label
    for room in ("workshop", "breakfast nook", "cellar", "laundry", "attic", "lobby", "library", "loft"):
        for noun in ("lights", "lamp", "spotlights", "fan", "smart plug"):
            for state in ("off", "on"):
                for action in ("turn", "switch"):
                    yield f"{action} the {room} {noun} {state}", "device_control"
                    yield f"{action} {state} the {noun} in the {room}", "device_control"
        for color in ("orange", "pink", "yellow", "aqua", "warm white"):
            yield f"set the {room} lighting to {color}", "device_control"
            yield f"turn the {room} lights {color}", "device_control"
        for amount in (15, 45, 70, 95):
            yield f"dim the {room} ceiling lights to {amount} percent", "device_control"
            yield f"set the {room} lamps at {amount}%", "device_control"
    for count in ("six", "nine", "eighteen", "35", "twenty six", "50"):
        for unit in ("seconds", "minutes"):
            yield f"start a {count} {unit} countdown please", "voicepe_remote_timer"
            yield f"set my laundry timer for {count} {unit}", "voicepe_remote_timer"
    for topic in ("chocolate", "protein", "ice cream", "chickens", "mountains", "magnets", "oranges"):
        for prefix in ("Explain the history of", "Write a short poem about", "Give me a fun fact about"):
            yield f"{prefix} {topic}", "chat"


def contrasts(positives):
    rng = random.Random(109)
    for text in rng.sample(positives, min(620, len(positives))):
        yield rng.choice(["do not ", "don't ", "never ", "please don't ", "don't ever ", "you shouldn't ",
                          "I don't want you to ", "hold off on this: ", "no need to ", "don't actually ",
                          "cancel that, don't ", "avoid doing this: "]) + text, "negated"
        yield text + rng.choice([" once I leave", " if the gate is open", " only after the call", " in ten minutes",
                                 " later today", " when it's quiet", " unless I come back",
                                 " after sunset", " if tomorrow is sunny", " when the timer ends"]), "plan"
        yield text + rng.choice([" then ", " and ", " before you ", " and also ", ". Next "]) + rng.choice(positives), "plan"
        yield rng.choice(["how do I ", "what would happen if I ", "write a sentence that says ",
                          "tell me how to ", "I was going to ", "what does this mean: ",
                          "I'm not asking you to ", "someone told me to "]) + text, "plan"
    for stem in ("set", "turn", "adjust", "stop", "make", "switch", "move", "change", "close", "use"):
        for pronoun in ("those", "that one", "the same one", "them", "it", "these"):
            for modifier in ("again", "instead", "too", "as well"):
                yield f"{stem} {pronoun} {modifier}", "plan"


def variations():
    """Additional complete turns, including questions, multiword values and fillers."""
    rng = random.Random(2409)
    for place in ("upstairs", "conservatory", "study", "east wing", "barn", "dorm"):
        for pattern in ("turn the {} lamp lime", "switch off all the {} lamps", "turn off every {} bulb",
                        "turn the {} lights indigo", "switch all the {} lights off", "turn the {} fan off",
                        "turn on the {} lamp", "switch the {} lights on", "raise the {} blinds",
                        "make the {} lights amber", "set the {} lights to 75 percent"):
            for prefix in rng.sample(["can you ", "will you ", "could you ", "please ", "would you please ",
                                      "tater please ", "hey tater ", "hey can you "], 3):
                yield prefix + pattern.format(place), "device_control"
    for noun in ("floor lamps", "kitchen fan", "outlets", "desk light", "living area lamps", "wall lights", "bulbs"):
        for stem in ("turn", "switch", "shut"):
            yield f"{stem} the {noun} off", "device_control"
            yield f"please {stem} off the {noun}", "device_control"
    for minutes in ("two", "14", "twenty", "five", "seven"):
        for seconds in ("18", "45", "twenty", "thirty five"):
            yield f"set a timer for {minutes} minutes and {seconds} seconds", "voicepe_remote_timer"
            yield f"give me a countdown of {minutes} minutes {seconds} seconds", "voicepe_remote_timer"
    for subject in ("bathroom door", "kitchen window", "shed entrance", "gate", "patio door"):
        for prefix in ("Check if the ", "Did someone leave the ", "Is the ", "Do you know whether the "):
            yield prefix + subject + " open", "entry_sensor_status"
    for room in ("lounge", "basement", "entrance", "guest suite", "balcony"):
        for text in ("pause my music in the ", "stop playback in the ", "skip on my speaker in the ",
                     "next song in the ", "resume the playlist in the "):
            yield text + room, "music_control"
        for genre in ("blues", "pop", "rock and roll", "R and B", "folk", "quiet acoustic music"):
            for text in ("Put on ", "Start playing ", "I'd love to hear "):
                yield text + genre + " in the " + room, "music_play"
    for item in ("favorite foods", "shoe size", "middle name", "job title", "preferred units", "school"):
        yield "Erase the saved information about my " + item, "memory_remove"
        yield "Forget the stored fact about my " + item, "memory_remove"
        yield "What have you learned about my " + item, "memory_recall"
        yield "What information have I given you about my " + item, "memory_recall"
    for item in ("I have two cats", "my uncle is called Peter", "I grew up in France", "I love fishing"):
        for verb in ("Keep in mind that ", "Remember this fact about me ", "Please make a note in memory that "):
            yield verb + item, "memory_add"
    for condition in ("if the dog is asleep", "unless I call", "when it rains", "after dinner", "once she's home"):
        for action in ("start the fans", "switch on my lamp", "turn the lights teal", "stop the music", "call the den"):
            yield f"{condition} {action}", "plan"
            yield f"{action} {condition}", "plan"
    for modal in ("shouldn't", "mustn't", "cannot", "should not", "should never", "must not"):
        for action in ("open the blinds", "turn the light on", "switch off all lights", "play that song", "message Rob"):
            yield f"you {modal} {action}", "negated"
    for text in ("I can't locate my phone", "I lost my mobile again can you call it", "Where is my phone please",
                 "I can't find my handset can you make it beep", "Could you ring my phone for me"):
        yield text, "find_my_phone"
    for phrase in ("Monday", "this week", "next month", "today", "tonight"):
        for prefix in ("Read my calendar for ", "What meetings are scheduled for ", "Give me my agenda for "):
            yield prefix + phrase, "personal_calendar"
    for topic in ("gardening", "bread making", "string theory", "baking", "geometry", "music theory", "light bulbs"):
        for phrase in ("Teach me a little about ", "What is the history of ", "Help me understand ", "How does one learn "):
            yield phrase + topic, "chat"


def additional_pairs(catalog):
    """Balance lookalike applications and instructional vs imperative language."""
    rng = random.Random(316)
    actions = [text for text, _ in tool_seeds(catalog)]
    for text in actions:
        for prefix in rng.sample(("How can someone ", "Help me learn how to ", "Explain how to ", "I wonder how to ",
                                  "How would you ", "Show me the steps to ", "Explain why people ",
                                  "Can you teach me to ", "What happens when I ", "I wish I could ",
                                  "It would be a mistake to ", "The manual says to ", "I already tried to ",
                                  "Can you explain how I would ", "How would I go about trying to "), 3):
            yield prefix + text, None, "plan"
    for text in rng.sample(actions, 180):
        yield text + rng.choice([" but don't do it", " is what I said yesterday", " is an example",
                                 " but wait for my approval", " without actually doing anything",
                                 " only if I ask", " and then tell me the time"]), None, "plan"
    for noun in ("bedroom lamp", "hallway blinds", "kitchen heater", "overhead lights", "music", "house thermostat"):
        for pattern in ("Don't touch the {}", "Do nothing to the {}", "Please leave the {} alone",
                        "I don't need changes to the {}", "Keep the {} as they are", "Never change my {}"):
            yield pattern.format(noun), None, "negated"
    for room in ("guest room", "garage", "cellar", "studio", "attic", "yard"):
        for prefix in ("Can you stop", "Pause", "Skip", "Resume", "Stop", "Restart"):
            yield f"{prefix} playback on the {room} speaker", "music_control", "tool"
        for what in ("new country", "some jazz", "a little piano music", "swing music", "some folk songs"):
            yield f"Could you put {what} on in the {room}", "music_play", "tool"
            yield f"Play {what} on Roon in the {room}", "roon_music", "tool"
            yield f"Play {what} in the {room} through Music Assistant", "music_assistant", "tool"
    for title in ("Dunkirk", "Rocketman", "Mulan", "The Martian", "Frozen", "Contact", "Pinocchio"):
        yield f"Look up movie information on Overseerr for {title}", "overseerr_details", "tool"
        yield f"Add the film {title} to Overseerr", "overseerr_request", "tool"
        yield f"Send a request for {title} on Overseerr", "overseerr_request", "tool"
        yield f"Start playing {title} in the bedroom", "tater_tube_play", "tool"
    for item in ("diet", "home town", "interests", "friends", "address", "pet", "favorite game", "allergies"):
        for verb in ("forget", "erase", "remove"):
            yield f"Please {verb} my stored {item} information", "memory_remove", "tool"
        for verb in ("told", "shared with", "mentioned to"):
            yield f"What have I {verb} you about my {item}", "memory_recall", "tool"
    for name in ("rice", "french fries", "homework", "sleep", "eggs", "exercise", "tea", "bread"):
        for prefix in ("cancel", "stop", "pause", "check"):
            yield f"{prefix} the timer for {name}", "voicepe_remote_timer", "tool"
        for prefix in ("start", "set", "give me"):
            yield f"{prefix} a {name} timer", None, "plan"
    for subject in ("gardening", "gravity", "dinosaurs", "lamps", "clocks", "music", "books", "storms", "batteries"):
        for phrase in ("Can we discuss ", "Tell me a story about ", "Write a few lines on ",
                       "Tell me something about ", "What do you think of ", "I'd like to talk about ",
                       "Why are people fascinated by ", "I have a question about "):
            yield phrase + subject, "chat", "chat"
    for subject in ("my clock", "the lights", "the printer", "my smart speaker", "the new lamp", "the monitor"):
        for phrase in ("Fine now thanks for fixing ", "I love ", "I've been thinking about ",
                       "It looks like you fixed ", "I'm so glad you fixed "):
            yield phrase + subject, "chat", "chat"
    for subject in ("profile", "flight", "account", "seat", "booking", "switch", "meeting", "gadget"):
        for pattern in ("Cancel my {}", "Move my {}", "Show the {}", "Modify the {}"):
            yield pattern.format(subject) + " if it's possible tomorrow", None, "plan"


def reference_pairs(catalog):
    """Vary objects, destinations and modifiers while keeping operation words fixed."""
    rng = random.Random(9741)
    originals = list(tool_seeds(catalog))
    for request, label in originals:
        reference = rng.choice(("like before", "using the last selection", "matching the previous one",
                                "to match that", "as we discussed earlier", "as before",
                                "using the same settings as last time", "like the others", "in the other one",
                                "to match the last one", "using those options", "from the previous chat",
                                "to match the earlier ones", "the same way as yesterday", "instead of that"))
        yield request + " " + reference, "plan"
        yield rng.choice(("would you please ", "hey could you ", "can you ", "please just ",
                          "can we ", "would you mind helping me ", "will you ")) + request, "tool"
    groups = [
        ("an album", "Kind of Blue", "Roon"), ("a film", "The Iron Giant", "Overseerr"),
        ("a song", "Purple Rain", "Music Assistant"), ("a TV show", "Doctor Who", "Overseerr"),
        ("a clip", "Ocean Waves", "Tater Tube"), ("a movie", "Encanto", "the media server"),
        ("a series", "Friends", "the library"), ("a book", "Dracula", "the book service"),
        ("a file", "labels.txt", "the backup"), ("a report", "annual sales", "the dashboard"),
        ("a playlist", "Afternoon", "the music library"), ("a video", "Snow Day", "the archive"),
    ]
    for noun, name, provider in groups:
        for verb in ("Play", "Find", "Request", "Look up", "Get", "Add", "Search for", "Download"):
            for prep in rng.sample(("via", "through", "from", "in", "on"), 2):
                yield f"{verb} {noun} {prep} {provider}", "plan"
                yield f"{verb} {name} {prep} {provider}", "tool"
                yield f"{verb} the {noun.split()[-1]} {name} {prep} {provider}", "tool"
    for subject in ("music", "film", "forecast", "bulbs", "camera", "podcast", "novel", "file"):
        for pattern in ("show me the {} you mentioned", "select a {} like the previous one",
                        "how about the {} from before", "try the other {} this time"):
            yield pattern.format(subject), "plan"


def corpus(catalog, massive):
    from hydra import DECISION_ROUTER_BENCHMARK_CASES
    from .shortcut_check import LIGHTS
    records = {}
    reserved = {tuple(words(c["message"])) for c in DECISION_ROUTER_BENCHMARK_CASES}

    reserved.update(tuple(words(q)) for q in LIGHTS)

    def add(text, intent, route=None):
        key = tuple(words(text))
        if not key or key in reserved or key in records:
            return
        records[key] = (text, intent, route)

    for turn in turns():
        if "negated" in turn.tags:
            add(turn.text, "plan", "negated")
    for text, label in commands(catalog):
        add(text, label, "chat" if label == "chat" else "tool")
    for text, label in training(massive):
        add(text, label)
    for turn in turns():
        key = tuple(words(turn.text))
        if key in records and not records[key][2]:
            records[key] = (*records[key][:2], "tool" if turn.target is not None else turn.route)
    for text, kind in contrasts([t for t, _, k in records.values() if k == "tool"]):
        add(text, None, kind)
    for text, label in variations():
        if label in ("negated", "plan"):
            add(text, None, label)
        else:
            add(text, label, "chat" if label == "chat" else "tool")
    for text, intent, route in additional_pairs(catalog):
        add(text, intent, route)
    return list(records.values())


def extra_records(records, catalog):
    used = {tuple(words(t)) for t, _, _ in records}
    for text, kind in reference_pairs(catalog):
        key = tuple(words(text))
        if key not in used:
            used.add(key)
            yield text, None, kind


def classifier(x, y):
    calibration, labels = [], []
    hits = 0
    for train, held in StratifiedKFold(4, shuffle=True, random_state=72).split(x, y):
        model = fit_classifier(x[train], y[train])
        scores = model.decision_function(x[held])
        correct = scores.argmax(axis=1) == y[held]
        hits += int(correct.sum())
        sims = x[held] @ prototypes(x[train], y[train]).T
        calibration.extend(confidence_features(scores, sims))
        labels.extend(correct)
        idx = np.arange(0, len(held), 4)
        scores[idx, y[held[idx]]] = -np.inf
        sims[idx, y[held[idx]]] = -np.inf
        calibration.extend(confidence_features(scores[idx], sims[idx]))
        labels.extend([False] * len(idx))
    confidence = LogisticRegression(C=5, max_iter=350).fit(calibration, labels)
    print("Out of fold intent accuracy", round(hits/len(y), 4), flush=True)
    model = fit_classifier(x, y)
    return dict(weights=model.coef_.T, bias=model.intercept_, means=prototypes(x, y),
                reliability=confidence.coef_[0], intercept=confidence.intercept_[0])


def eligibility(vectors, examples):
    from scipy.sparse import csr_matrix, hstack
    # Conversational turns are underrepresented in the command contrasts.
    examples = [(text, label, "chat" if not kind and label == "chat" else kind)
                for text, label, kind in examples]
    inds = [i for i, (_, _, kind) in enumerate(examples) if kind]
    features = [ngrams(examples[i][0]) for i in inds]
    counts = Counter(token for grams in features for token in grams)
    vocab = {key: i for i, key in enumerate(sorted(k for k, count in counts.items() if count >= 4))}
    rows, cols = zip(*((i, vocab[g]) for i, grams in enumerate(features) for g in grams if g in vocab))
    sparse = csr_matrix((np.ones(len(rows)), (rows, cols)), shape=(len(inds), len(vocab)))
    x = hstack((vectors[inds] * 2, sparse), format="csr")
    model = LogisticRegression(C=4, max_iter=500, class_weight={
        "chat": 4., "negated": 2., "plan": 1., "tool": 2.5,
    }).fit(x, [examples[i][2] for i in inds])
    assert list(model.classes_) == ["chat", "negated", "plan", "tool"]
    return dict(gate_vocab=list(vocab), standalone_w=model.coef_.T, standalone_b=model.intercept_)


def context_fit(vectors, examples, backbone, root):
    """Include near-duplicate full commands after earlier turns on the same topic."""
    from tater.llm.decision.encoder import Encoder
    from tater.llm.decision.multi import shared_features
    with np.load(root / "multi.npz", allow_pickle=False) as data:
        params = dict(data)
    vocab = {g: i for i, g in enumerate(params["vocab"])}
    lookup = {tuple(words(text)): i for i, (text, _, _) in enumerate(examples)}
    base = list(turns())
    extra = sorted({s for t in base for s in (t.text, t.previous) if s and tuple(words(s)) not in lookup})
    new = Encoder(root, backbone).encode(extra)
    lookup.update({tuple(words(s)): len(vectors)+i for i, s in enumerate(extra)})
    x = np.vstack((vectors, new))
    features, flags = [], []

    def add(text, history, dependent):
        ids = [lookup[tuple(words(s))] for s in (text, *history) if s]
        common, pair = shared_features(text, x[ids], vocab)
        features.append(np.r_[common, pair])
        flags.append(dependent)

    for t in base:
        add(t.text, [t.previous], "context" in t.tags)
    rng = random.Random(1471)
    complete = [t for t, _, kind in examples if kind == "tool"]
    for t in rng.sample(complete, min(len(complete), 1250)):
        add(t, [rng.choice(complete), t], False)
    for t, _, kind in examples:
        if kind == "plan" and set(words(t)).intersection({"same", "it", "them", "instead", "those"}):
            add(t, [rng.choice(complete)], True)
    model = LogisticRegression(C=6, max_iter=500).fit(np.vstack(features), flags)
    width = len(params["context_w"])
    params["weights"][:, 0] = model.coef_[0, :-width]
    params["context_w"] = model.coef_[0, -width:]
    params["bias"][0] = model.intercept_[0]
    np.savez_compressed(root / "multi.npz", **params)


def train_completeness(base, destination, catalog):
    """Learn the difference between creating a task and inspecting an existing one."""
    from tater.llm.decision.details import features
    from scipy.sparse import csr_matrix

    rng = random.Random(553)
    rows = [(text, False) for text, _ in commands(catalog)]
    for turn in turns():
        rows.append((turn.text, "incomplete" in turn.tags))
    for object_name in ("timer", "countdown", "alarm", "reminder", "wake up call", "appointment"):
        for name in ("soup", "coffee", "my run", "lunch", "piano practice", "work", "my break", "cooking",
                     "sleep", "the kids", "my study", "the living room", "dinner", "the laundry", "homework"):
            for prefix in ("set", "start", "schedule", "create", "I need", "can you do", "give me"):
                quantity = rng.choice(("12 minutes", "nine seconds", "an hour", "a quarter hour",
                                       "ten minutes", "tomorrow at five", "28 seconds", "noon", "two hours"))
                noun = f"a {object_name}"
                rows.extend([
                    (f"{prefix} {noun} for {name}", True),
                    (f"{prefix} a {name} {object_name}", True),
                    (f"{prefix} {noun} for {name} for {quantity}", False),
                    (f"{prefix} {noun} for {quantity}", False),
                    (f"{prefix} a {quantity} {object_name} for {name}", False),
                    (f"{prefix} {noun} for {quantity} called {name}", False),
                ])
            for verb in ("cancel", "stop", "pause", "check", "resume", "how much time is left on",
                         "show me", "delete", "when is", "what's left on", "clear"):
                rows.append((f"{verb} the {object_name} for {name}", False))
                rows.append((f"{verb} my {name} {object_name}", False))
    for text, _ in tool_seeds(catalog):
        rows.append((text + rng.choice((" but I don't know what time", " but I'm not sure for how long",
                                       " but I haven't picked one", " wait I need to decide", " but not yet",
                                       " but I haven't decided yet")), True))
    counts = Counter(g for text, _ in rows for g in features(text))
    vocab = {g: i for i, g in enumerate(sorted(g for g, n in counts.items() if n >= 4))}
    row_ids, col_ids = zip(*((i, vocab[g]) for i, (t, _) in enumerate(rows)
                             for g in features(t) if g in vocab))
    x = csr_matrix((np.ones(len(row_ids)), (row_ids, col_ids)), shape=(len(rows), len(vocab)))
    labels = [flag for _, flag in rows]
    model = LogisticRegression(C=3, max_iter=300).fit(x, labels)
    with np.load(base / "details.npz", allow_pickle=False) as arrays:
        np.savez_compressed(destination / "details.npz", **dict(arrays),
                            omission_vocab=list(vocab), omission_w=model.coef_[0], omission_b=model.intercept_[0])
    print(len(rows), "completeness examples", flush=True)


@threadpool_limits.wrap(limits=3)
def fit(base, destination, catalog):
    from hydra import _short_text
    records = corpus(catalog, base / "massive")
    print(len(records), "examples", Counter(row[2] for row in records), flush=True)
    labels = [intent for _, intent, _ in records if intent]
    names, y = np.unique(labels, return_inverse=True)
    print(len(names), "classes", flush=True)
    targets = ["|".join((name, *ALTERNATIVES.get(name, ()))) for name in names]
    signatures = {signature(t["id"], _short_text(t["description"], limit=96)) for t in catalog}
    for backbone in ("bge", "minilm"):
        root = destination / backbone
        root.mkdir(exist_ok=True, parents=True)
        for key in ("onnx", "tokenizer.json", "router.npz", "multi.npz"):
            source = base / backbone / key
            if source.is_dir():
                shutil.copytree(source, root / key, dirs_exist_ok=True)
            else:
                shutil.copyfile(source, root / key)
        print("Embedding", backbone, flush=True)
        vectors = embed(root, backbone, [t for t, _, _ in records])
        x = vectors[[i for i, row in enumerate(records) if row[1]]]
        center = x.mean(axis=0)
        params = classifier(normalize(x - center), y)
        examples = list(extra_records(records, catalog))
        from tater.llm.decision.encoder import Encoder
        extra = Encoder(root, backbone).encode([t for t, _, _ in examples], batch_size=24)
        gate = eligibility(np.vstack((vectors, extra)), records + examples)
        print("Additional standalone examples", len(examples), flush=True)
        context_fit(vectors, records, backbone, root)
        with np.load(base / backbone / "intents.npz", allow_pickle=False) as v1:
            # Bind additional shortcuts only to the actual Hydra metadata. Unseen
            # definitions keep the generic capability matching path.
            signatures_all = sorted(signatures | set(v1["signatures"]))
            np.savez_compressed(root / "intents.npz", backbone=backbone, center=center, targets=targets,
                                signatures=signatures_all, vocabulary=v1["vocabulary"],
                                defer_w=v1["defer_w"], defer_b=v1["defer_b"], **params, **gate)
    train_completeness(base, destination, catalog)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lab", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("catalog", type=Path)
    args = parser.parse_args()
    if args.lab.resolve() == args.destination.resolve():
        parser.error("Choose a separate output folder")
    fit(args.lab, args.destination, json.loads(args.catalog.read_text()))
