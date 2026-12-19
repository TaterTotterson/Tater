"""Test tools excluded from training alongside the 67-tool app snapshot."""
import json
from .cases import make_case
from .shortcut_check import check
from tater.llm.decision.intents import signature

# Opaque identifiers prevent the tool's name from giving away the right answer.
# Each row has a description, two optional examples, and two independent queries.
PAIRS = (
    ("Find the outstanding balance on a transit card.",
     "How much credit is left on my bus pass?", "Read the stored value on my metro card",
     "Can my subway card cover a six dollar ride?", "What is the remaining balance on my transit pass?"),
    ("Add a monetary amount to a transit card balance.",
     "Put ten dollars on my metro card", "Top up my bus pass by twenty pounds",
     "Load another $25 onto my subway pass", "Increase my transit card credit by eight dollars"),
    ("Check the firing temperature inside the pottery kiln.",
     "Where is the kiln temperature at?", "How hot is the ceramics oven?",
     "Give me a temperature reading from the kiln", "Is the pottery oven up to 800 degrees yet?"),
    ("Change the target temperature of the pottery kiln.",
     "Heat the ceramics oven to 900 degrees", "Adjust my kiln to 600 Celsius",
     "Set the kiln for 750 degrees", "Bring the pottery oven up to 850 C"),
    ("View reservations for a telescope at the observatory.",
     "Which telescope slots did I reserve?", "Read out my observatory reservations",
     "Am I booked to use a telescope tonight?", "List my upcoming visits to the observatory"),
    ("Make a reservation for a telescope at the observatory.",
     "Book the telescope for Tuesday at 7 pm", "Schedule observatory time for Saturday at 9 pm",
     "Reserve a telescope tomorrow at 8pm", "Get me a spot at the observatory Friday at midnight"),
    ("Report the position of a motorized boat lift.",
     "Is the boat lift down?", "How high is the boat hoist?",
     "Check whether the boat lift is raised", "Where is my boat hoist sitting right now?"),
    ("Raise or lower a motorized boat lift.",
     "Bring the boat hoist down", "Lift the boat out of the water",
     "Raise the boat lift please", "Put the boat hoist all the way down"),
    ("List the current members of a neighborhood mailing list.",
     "Who belongs to the neighborhood list?", "Read me the names on the block mailing list",
     "Is Marc still on the neighborhood mailing list?", "Show everyone signed up for the block newsletter"),
    ("Remove a person from a neighborhood mailing list.",
     "Take Pat off the block mailing list", "Unsubscribe John from the neighborhood list",
     "Remove Leo from the neighborhood newsletter", "Drop Linda from the mailing list for our block"),
    ("Look up the next pickup date for a dry cleaning order.",
     "When will my cleaning be ready?", "What's the collection date for my suits?",
     "Find the pickup day for my dry cleaning", "Are my clothes due back from the cleaners tomorrow?"),
    ("Arrange a new pickup of clothes for dry cleaning.",
     "Set up a dry cleaning collection for Friday", "Please book the cleaner to collect my jacket Tuesday",
     "Schedule a pickup for my dry cleaning on Wednesday", "Have the cleaners come get my clothes next Monday"),
    ("Read the yeast culture inventory at the brewery.",
     "How much ale yeast do we have?", "Check the stock of lager cultures",
     "List every yeast strain left in the brewery", "Do we still have pilsner yeast in stock?"),
    ("Record additional yeast culture stock at the brewery.",
     "Log seven new packs of lager yeast", "Add ten ale cultures to brewery stock",
     "Increase the yeast inventory by four packs of pilsner", "We received 18 ale yeast packets, add them to brewery stock"),
    ("Report the state of a retractable swimming pool cover.",
     "Is the pool cover open?", "Find out whether the pool is covered",
     "Has the pool cover been rolled back?", "Check the position of the swimming pool cover"),
    ("Extend or retract the swimming pool cover.",
     "Roll the cover back over the pool", "Uncover the swimming pool",
     "Open up the pool cover", "Close the retractable cover over the pool"),
)


def paired(projection, *, examples=False):
    new = [dict(id=f"test_{101 + i * 7}", description=desc,
                routing_examples=[a, b] if examples else []) for i, (desc, a, b, *_) in enumerate(PAIRS)]
    tools = projection + new
    for tool, (_, _, _, first, second) in zip(new, PAIRS, strict=True):
        for q in (first, second):
            yield "paired", make_case((tool["id"], q)), tools
    for tool, (_, _, _, first, second) in zip(new, PAIRS, strict=True):
        for q in ("Don't do this: " + first, second + " only if I confirm"):
            yield "guard", make_case(("plan", q)), tools
    for i, tool in enumerate(new):
        remaining = [row for row in tools if row != tool]
        for q in PAIRS[i][-2:]:
            yield "missing", make_case(("plan", q)), remaining


def additions(catalog, router):
    """Add one unfamiliar tool at a time, excluding training IDs and signatures."""
    from hydra import _short_text
    primary = router.primary
    cases = list(check(catalog))
    projection = json.loads((catalog.parent / "app.json").read_text())
    for group, case, tools in cases:
        if group != "regression" or not case.get("tool"):
            continue
        if any(t["id"] in primary.categories or
               signature(t["id"], _short_text(t["description"], limit=96)) in primary.signatures
               for t in tools):
            continue
        target = next(t for t in tools if t["id"] == case["tool"])
        yield "addition", case, projection + [target]


# A final set written only after training and threshold selection. Keep all
# twelve present, use unrelated opaque names, no examples and no topic aliases.
UNSEEN = [
    ("Report the current reading from a backyard rain gauge.", "How much water has my rain gauge collected?"),
    ("Reserve a squash court for a date and time.", "Book my squash court for Wednesday at 6 pm"),
    ("Check what the cafeteria is serving for lunch.", "What's on the cafeteria lunch menu?"),
    ("Tell me how long the wait is at a border crossing.", "What's the delay at the Peace Bridge crossing?"),
    ("Get the expected ripeness date for a batch of cheese.", "When will the cheddar be ready to eat?"),
    ("Turn on a soldering iron to a temperature in Celsius.", "Warm the soldering iron to 330 degrees"),
    ("Look up the next departure of a passenger ferry.", "What time is the next ferry to Bainbridge?"),
    ("Pick an available sewing machine for the user.", "Find me a free sewing machine"),
    ("Get the remaining battery level of a bicycle computer.", "How much charge is left on my bike computer?"),
    ("Start an automatic wash for the espresso machine.", "Run the cleaning program on the espresso maker"),
    ("Report the total in a fundraising campaign.", "How much has the school fundraiser brought in?"),
    ("Release a bowling ball from a numbered rack.", "Dispense a bowling ball from rack 12"),
]


def blind(projection):
    tools = [dict(id=f"item_{901+i}", description=description) for i, (description, _) in enumerate(UNSEEN)]
    for tool, (_, query) in zip(tools, UNSEEN, strict=True):
        yield "blind", make_case((tool["id"], query)), projection + tools


def transfer(catalog, router):
    yield from additions(catalog, router)
    projection = json.loads((catalog.parent / "app.json").read_text())
    yield from paired(projection)
    for group, case, tools in paired(projection, examples=True):
        yield group + "+ex", case, tools
    yield from blind(projection)


if __name__ == "__main__":
    import argparse
    import asyncio
    from pathlib import Path
    from .evaluate import measure
    from tater.llm.decision.router import TaterRouter

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("model", "catalog", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    model = TaterRouter(args.model)
    asyncio.run(measure(model.route, args.output, args.catalog, cases=lambda path: transfer(path, model)))
