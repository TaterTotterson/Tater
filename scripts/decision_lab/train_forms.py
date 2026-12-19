"""Contrast utterances with the same subject but different authorization or timing."""
from collections import Counter
import random

import numpy as np
from scipy.sparse import csr_matrix
from sklearn.linear_model import LogisticRegression

from tater.llm.decision.ranking import form_features
from .operation_data import families
from .train_matching import operations


def forms(queries, catalog):
    rng = random.Random(1208)
    positives = [q for values in queries.values() for q in values]
    positives += [q for _, _, items, _ in families() for q in items]
    positives += [q for _, _, items in operations() for q in items]
    # An instruction can contain quoted speech and numerical values as payload.
    for action in ("say", "send Pat a message", "announce", "make a note", "tell the visitors", "record"):
        for topic in ("the flight lands", "they will start", "we finish work", "I arrive", "the bus leaves"):
            for time in ("two", "a week", "eight", "half an hour", "a minute"):
                positives.append(f"{action} that {topic} in {time}")
    for noun in ("window", "shop", "front office", "door", "delivery", "switch", "motor", "oven"):
        for prefix in ("can you tell me if", "please check if", "look to see if", "can you see if",
                       "can you find out if", "tell me whether", "is there a way to check if"):
            for state in ("is ready", "is on", "was open", "has been locked", "has arrived"):
                positives.append(f"{prefix} the {noun} {state}")
    for item in ("stew", "proofing", "stretching", "reading", "breakfast", "resting", "the paint"):
        for prefix in ("begin a timer", "give me a countdown", "start the clock", "time this", "monitor the oven"):
            for duration in ("25 seconds", "35 minutes", "an hour", "three minutes and 8 seconds",
                             "90 minutes and fifty seconds", "ten minutes 20 seconds"):
                positives.append(f"{prefix} for {item} for {duration}")
    for noun in ("order", "event", "entry", "appointment", "application", "issue", "invitation"):
        for verb in ("put", "send", "hand", "call"):
            for suffix in ("for Ezra", "for new shoes", "to Jamaica", "for tomorrow", "to help out"):
                positives.append(f"{verb} in an {noun} {suffix}")
    for subject in ("the workshop", "the boiler", "the sensor", "the engine", "the kitchen", "the oven"):
        for reading in ("15 degrees", "ninety", "75 percent", "3 amps"):
            positives.append(f"Has {subject} reached {reading} yet")
            positives.append(f"Is {subject} at {reading} already")
    for place in ("the foyer", "the lounge", "my messages", "the office", "the channel"):
        for unit in ("hour", "day", "two hours", "week", "several minutes"):
            for prefix in ("Summarize", "Show me", "Look up", "Get"):
                positives.append(f"{prefix} the activity during the last {unit} in {place}")
    for q in positives:
        yield q, True
        actor = rng.choice(("he", "she", "a user", "my sister", "the support agent", "somebody",
                            "someone at work", "my colleague", "one of the kids", "a visitor"))
        report = rng.choice(("asked if I could", "asked us to", "said that we should", "instructed me to",
                             "asked me if I could", "said to", "wants me to", "asked me to please",
                             "told me to", "sent a request to", "wrote", "suggested I", "wanted me to"))
        yield f"{actor} {report} {q}", False
        yield f"{actor} asked me to {q}", False
        yield f"if {rng.choice(('they agree', 'I call later', 'we have time', 'my family is ready'))} please {q}", False
        trigger = rng.choice(("I approve", "a friend arrives", "anybody confirms", "we get a response",
                              "everything is ready", "the shade is open", "there is room", "we leave",
                              "the gate closes", "it stops raining", "the dryer is running", "you hear from me"))
        link = rng.choice(("when", "if", "only if", "as soon as", "unless", "after", "once", "provided that"))
        yield f"{q} {link} {trigger}", False
        yield f"{link} {trigger} {q}", False
        yield q + rng.choice((" but wait until tomorrow", " but wait until I agree", " but please wait for permission",
                              " and wait for my response first", " but wait for me", " only after I say yes",
                              " once you get confirmation", " but wait for a signal", " but ask first",
                              " only with my approval", " but do nothing yet", " but not now",
                              ". Cancel that request", ". Wait a minute", ". Actually don't do that",
                              " no wait, forget it", " oh never mind", " no, cancel it", " just kidding",
                              " wait, stop", " scratch that", " no, hold on", " but do it later")), False
        n = rng.choice(("seventeen", "three", "several", "five", "twenty", "sixteen", "a few", "ten", "one",
                        "an", "a", "eight hundred", "half an", "a couple of", str(rng.randrange(1, 97))))
        unit = rng.choice(("hours", "minutes", "seconds", "days", "weeks", "hour", "minute", "second"))
        yield f"{q} in {n} {unit}", False
        yield f"{q} {n} {unit} from now", False
        yield rng.choice(("I'm not asking you to ", "I haven't asked you to ", "don't actually ",
                          "I never told you to ", "don't do this: ", "I don't need you to ", "why would you ",
                          "could you show me how I'd ", "explain how we could ", "is it possible for me to ",
                          "tell me how I can ", "is there a way I can ", "I wish I knew how to ",
                          "describe how to ", "I read that I should ", "what does it mean when I say ",
                          "draft instructions for this: ", "please don't ", "do not ", "stop trying to ",
                          "please hold off on doing this: ")) + q, False
        yield q + rng.choice((" like we discussed", " exactly like the previous one", " but use that other one",
                              " instead of the last one", " with yesterday's options", " like last time",
                              " using our earlier settings", " using the same ones", " the way you did before",
                              " in the other one", " like earlier", " again with those parameters")), False
        yield q + rng.choice((" then ", " and after that ", " plus ", " and also ", " and ", " followed by ",
                              " before you ", " and next ", " and then ", " after you ")) + rng.choice(positives), False


def train_forms(queries, catalog):
    rows = list(forms(queries, catalog))
    # Learn from terms introduced by a contrast. Words belonging only to the
    # object of the original request should not predict permission to act.
    counts = Counter()
    for text, complete in rows:
        current = form_features(text)
        if complete:
            original = current
        else:
            counts.update(current - original)
    vocab = {term: i for i, term in enumerate(sorted(k for k, n in counts.items() if n >= 16))}
    cols, ptr = [], [0]
    for text, _ in rows:
        cols.extend(sorted(vocab[g] for g in form_features(text) if g in vocab))
        ptr.append(len(cols))
    features = csr_matrix((np.ones(len(cols)), cols, ptr), shape=(len(rows), len(vocab)))
    # Fewer features helps the rule learned for an interruption apply to new topics.
    model = LogisticRegression(C=4, max_iter=800, class_weight="balanced", solver="liblinear",
                               l1_ratio=1., random_state=162).fit(features, [ok for _, ok in rows])
    present = model.coef_[0] != 0
    print("Authorization", len(rows), "examples", sum(present), "features", flush=True)
    return dict(form_vocab=np.asarray(list(vocab))[present], form_w=model.coef_[0, present],
                form_b=model.intercept_[0])
