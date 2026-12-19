"""Train independent capability requirements and spoken evidence classifiers."""
import argparse
from collections import Counter
from pathlib import Path
import random

import numpy as np
from scipy.sparse import csr_matrix
from sklearn.linear_model import LogisticRegression
from threadpoolctl import threadpool_limits

from tater.llm.decision.details import SLOTS, features


def phrases(groups):
    return tuple(value.strip() for value in groups.split("|"))


def descriptions():
    rng = random.Random(238)
    requirements = {
        "quantity": phrases("quantity|amount|count|weight|volume in ml|number of portions|temperature in degrees|"
                            "duration|interval in minutes|mass in grams|distance in miles|percentage|amount in ounces"),
        "identifier": phrases("identifier|id|number|numeric code|serial number|reference|tracking number|"
                              "account number|registration number|confirmation code|reference number|ticket ID"),
        "date": phrases("date|day of the week|calendar day|booking date|arrival day|weekday|specified day"),
        "time": phrases("time of day|time|hour|starting time|appointment time|start time|arrival time"),
    }
    for name in phrases("room|vehicle|bench|invoice|machine|plot|shipment|screen|studio|course|item|delivery|gate"):
        for spec in ("specific", "provided", "given", "specified", "selected", "required", "requested"):
            for attribute in ("target level", "brightness", "intensity", "heat", "setting"):
                for unit in ("percentage", "amount", "quantity", "value in degrees"):
                    yield f"Set {name} {attribute} to a {spec} {unit}", ("quantity",)
                yield f"Set the {name} {attribute} to a preset", ()
            for label, options in requirements.items():
                slot = rng.choice(options)
                action = rng.choice(("Schedule", "Get", "Change", "Select", "Process", "Report"))
                yield f"{action} a {name} with a {spec} {slot}", (label,)
                yield f"{action} the {name} by {name} {slot}", (label,)
                yield f"{action} the {spec} {slot} for a {name}", (label,)
            yield f"Reserve a {name} for a {spec} date and time", ("date", "time")
            yield f"Reserve a {name} on a {spec} day at an hour", ("date", "time")
            yield f"Get details of a {spec} {name} by name", ()
            yield f"Check the {name} for a {spec} user", ()
        for attribute in ("number of items", "time remaining", "amount left", "current volume",
                          "temperature", "status", "quantity available", "location", "date of last service",
                          "opening time", "registration number", "duration", "schedule", "current levels"):
            yield f"Read the {attribute} of a {name}", ()
            yield f"Show the {name} {attribute}", ()
        for action in ("Display", "Report", "Show", "Look up", "Get", "Calculate", "Estimate", "Find"):
            for attr in ("travel duration", "opening time", "service date", "maximum amount", "reference number"):
                yield f"{action} the {attr} of a {name}", ()
                yield f"{action} {attr} for the given {name}", ()
            yield f"{action} the location of a {name} by customer number", ("identifier",)
            yield f"{action} the status of a {name} by membership ID", ("identifier",)
            yield f"{action} the temperature at a {name} on a given date", ("date",)
            yield f"{action} availability of {name} for a given day and time", ("date", "time")
            for attribute in ("travel time", "time", "delivery date", "duration", "capacity", "total amount"):
                yield f"{action} {name} {attribute} to a given destination", ()
                yield f"{action} {name} {attribute} from local data", ()
        for adj in ("numbered", "individually numbered"):
            yield f"Unlock a {adj} {name}", ("identifier",)
        yield f"Adjust the amount of material for a {name}", ("quantity",)
        yield f"Start a {name} for a set duration", ("quantity",)
        yield f"Open a {name} for a user", ()
        yield f"Get real time information about a {name}", ()


def correspondence(kind):
    """Distinguish composing or delivering content from reading existing messages."""
    rng = random.Random(493)
    for _ in range(450):
        channel = rng.choice(phrases("room|channel|office|home|club|family|group|staff|department|desk"))
        noun = rng.choice(phrases("message|post|announcement|broadcast|email|notification|bulletin|spoken announcement"))
        if kind == 0:
            verb = rng.choice(phrases("Send|Broadcast|Post|Share|Deliver|Publish|Create"))
            yield f"{verb} a {noun} to a {channel}", ("content",)
            yield f"{verb} a one-time {noun} over the local network", ("content",)
            yield f"Read the last {noun} for a {channel}", ()
            yield f"Look up {noun} status or history", ()
            yield f"Send an existing file or document to a {channel}", ()
            yield f"Start or stop a live stream in a {channel}", ()
        else:
            verb = rng.choice(phrases("send|do|give|make|record|share|publish|post"))
            address = rng.choice((f"to the {channel}", "for us", "please", "for me", "", "right now"))
            base = rng.choice((f"{verb} a {noun} {address}", f"announce {address}",
                               f"broadcast {address}", f"tell the {channel}", f"notify the {channel}"))
            message = rng.choice(phrases("I am here|there will be a delay|dinner is served|see you later|lunch break|"
                                         "happy birthday|we leave in an hour|hurry up|please call me|the guests arrived|come inside"))
            yield base, ()
            yield f"please {base}", ()
            yield f"{base} {rng.choice(('saying', 'that', 'to say', 'with the text', ''))} {message}", ("content",)
            yield f"{base} {message}", ("content",)
            # Vary the payload itself, so familiar greetings cannot stand in for
            # evidence that a body was supplied.
            subject = rng.choice(phrases("market|crew|heating|team|truck|group|client|show|clinic|plane"))
            event = rng.choice(phrases("is open|is ready|has left|was delayed|will start|is back|needs help|can go"))
            yield f"{base} that the {subject} {event}", ("content",)
            yield f"{base} saying the {subject} {event}", ("content",)


def requests():
    rng = random.Random(8394)
    quant = phrases("3|14|one|twenty six|sixty|five hundred|a dozen|half|one hundred|2.5|1/4")
    units = phrases("grams|ounces|ml|minutes|seconds|hours|cups|pounds|kilograms|drops|liters|percent|degrees|pieces|scoops|packets")
    references = phrases("42|twelve|eighty one|four hundred|six|RT20|X5|82463")
    dates = phrases("tomorrow|today|tonight|the day after tomorrow|Monday|Tuesday|Wednesday|Thursday|Friday|"
                    "Saturday|Sunday|next weekend|May 19|July 22nd|this evening")
    times = phrases("at 3|at noon|at midnight|at four|eight am|two in the afternoon|at eleven o'clock|"
                    "at seven thirty|at 6 pm|at 12:15|at 9am|at half past five")
    subjects = phrases("station|meeting|ticket|course|building|table|parcel|card|appointment|boat|cabinet|device|order")
    for _ in range(275):
        noun = rng.choice(subjects)
        start = rng.choice(("", "could you ", "please ", "okay ", "would you ", "I need you to "))
        d, t = rng.choice(dates), rng.choice(times)
        n, unit, ref = rng.choice(quant), rng.choice(units), rng.choice(references)
        verb = rng.choice(("track", "open", "locate", "find", "close", "tell me about", "look up"))
        yield f"{start}{verb} {noun} {ref}", ("identifier",)
        yield f"{start}{verb} {noun} number {ref}", ("identifier",)
        yield f"{start}where is {noun} {ref} right now", ("identifier",)
        yield f"{start}{verb} the {noun}", ()
        yield f"{start}what is the number of my {noun}", ()
        yield f"{start}where is the {noun} right now", ()
        yield f"{start}check my {noun} in {n} {unit}", ("quantity",)
        yield f"{start}schedule the {noun} {d} {t}", ("date", "time")
        yield f"{start}reserve a {noun} {d}", ("date",)
        yield f"{start}reserve a {noun} {t}", ("time",)
        yield f"{start}reserve a {noun} for me", ()
        yield f"{start}set the {noun} to {n} {unit}", ("quantity",)
        yield f"{start}add {n} {unit} of rice to the mix", ("quantity",)
        yield f"{start}add some dry ingredients to the mix", ()
        yield f"{start}give the {noun} {n} {unit} of water", ("quantity",)
        yield f"{start}get me {n} of the new items", ("quantity",)
        yield f"{start}get me some of the new items", ()
        yield f"{start}open {noun} {ref} for {n} {unit}", ("quantity", "identifier")
        yield f"{start}book a group of {n} for {d} {t}", ("quantity", "date", "time")


def contrasts(kind):
    """Vary the evidence separately from the object and the surrounding words."""
    rng = random.Random(200 + kind)
    noise = "the a an my your is it them new to get take have show what find cancel for its of by there at in where name keep when service site latest in near tell from do let which that open who bring any available a some now amount number time date day".split()
    if kind == 0:
        noise = [w for w in noise if w not in ("number", "amount", "date")]
        evidence = {
            "quantity": phrases("specified amount|quantity|amount|duration|in degrees|in grams|for a duration|by weight|specified count"),
            "identifier": phrases("by number|using a number|by ticket number|by reference|numbered|by tracking number|by ID|using an identifier"),
            "date": phrases("for a date|on a specified day|for a day|on a given date|for a particular day|on a selected day"),
            "time": phrases("specified time|for a time|at a given time|requested hour|at an assigned hour"),
        }
    else:
        evidence = {
            "quantity": phrases("three cups|15 minutes|two|a quarter|ten|5 kg|an hour|a minute|a day|a second|100 grams|one portion"),
            "identifier": phrases("number 621|item 7|seven|3|fourteen|AH157|504|reference AB56|id 22|four|two hundred"),
            "date": phrases("today|yesterday|tomorrow|tonight|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday|this afternoon|last night|next week|this morning|weekend|next month"),
            "time": phrases("at noon|at midnight|at 4 pm|at 9am|at eight|at 8|at six thirty|at 2:30|three pm|five am|noon|midnight|for noon|for 2 pm"),
        }
    for _ in range(360):
        left = " ".join(rng.choices(noise, k=rng.randrange(0, 7)))
        right = " ".join(rng.choices(noise, k=rng.randrange(0, 6)))
        yield f"{left} {right}", ()
        for name, choices in evidence.items():
            value = rng.choice(choices)
            tags = (name,)
            if kind and ("#" in features(value)) and len(features(value)) == 1:
                tags = ("identifier", "quantity")
            yield f"{left} {value} {right}", tags
    if kind:
        # A topic or a verb alone must not be evidence that a value was supplied.
        # Balance each carrier phrase with an identical example missing the value.
        verbs = phrases("cancel|open|arrange|tell me about|reserve|show|schedule|check|give me|modify|book|make|remove")
        nouns = phrases("appointment|deadline|schedule|reservation|meeting|delivery|order|booking|location|ticket|package")
        for _ in range(700):
            base = f"{rng.choice(verbs)} the {rng.choice(nouns)}"
            day = rng.choice(evidence["date"])
            time = rng.choice(evidence["time"])
            yield base, ()
            yield f"{base} on {day}", ("date",)
            yield f"{base} {time}", ("time",)
            yield f"{base} on {day} {time}", ("date", "time")
            yield f"{base} {rng.choice(evidence['identifier'])}", ("identifier",)
            yield f"{base} for {rng.choice(('an hour', 'a minute', 'a second', 'a day'))}", ("quantity",)
    if kind == 0:
        for noun in ("file", "site", "account", "document", "article", "library", "user", "flight"):
            for attr in ("id or name", "id or URL", "name or ID", "number or file", "time", "day", "date", "amount"):
                yield f"Read {noun} information by {attr} or other means", ()
                yield f"Find current {attr} for a {noun}", ()
            for alt in ("name", "reference", "URL", "label", "path"):
                yield f"Analyze a {noun} using its {noun}_id, {alt} or another source", ()
                yield f"Process {noun} with optional id or {alt}", ()
                yield f"Find a {noun} by {alt} using an optional date", ()
                yield f"Read the amount of {noun} matching the {alt}", ()


def matrix(rows, vocabulary):
    cols, indptr, labels = [], [0], []
    for text, tags in rows:
        cols.extend(sorted(vocabulary[g] for g in features(text) if g in vocabulary))
        indptr.append(len(cols))
        labels.append([slot in tags for slot in SLOTS])
    values = csr_matrix((np.ones(len(cols)), cols, indptr), shape=(len(labels), len(vocabulary)))
    return values, np.array(labels)


@threadpool_limits.wrap(limits=2)
def fit(path, *, additional=((), ())):
    corpora = [list(descriptions()) + list(contrasts(0)) + list(correspondence(0)),
               list(requests()) + list(contrasts(1)) + list(correspondence(1))]
    for rows, extra in zip(corpora, additional, strict=True):
        rows.extend(extra)
    counts = Counter(g for rows in corpora for text, _ in rows for g in features(text))
    vocabulary = {g: i for i, g in enumerate(sorted(g for g, n in counts.items() if n >= 4))}
    weights = np.zeros((len(vocabulary), 2, len(SLOTS)), dtype=np.float32)
    bias = np.zeros((2, len(SLOTS)), dtype=np.float32)
    for k, rows in enumerate(corpora):
        x, y = matrix(rows, vocabulary)
        for col in range(len(SLOTS)):
            model = LogisticRegression(C=4, class_weight="balanced", max_iter=250).fit(x, y[:, col])
            weights[:, k, col] = model.coef_[0]
            bias[k, col] = model.intercept_[0]
    np.savez_compressed(path, vocabulary=list(vocabulary), weights=weights, bias=bias, slots=SLOTS)
    print("detail training rows", *map(len, corpora))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    fit(parser.parse_args().path)
