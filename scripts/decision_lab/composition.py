"""Counterfactual pairs that distinguish an operation from a dependent request.

Train a language-only check on the relationships between clauses. It can only
refer a turn to the planner, never nominate or authorize a tool.
"""
import random

from .multi_data import turns
from .training_data import lines


def samples():
    rng = random.Random(278)
    actions = lines("""
        unlock the workshop|check the schedule|play rain sounds|stop the audiobook|switch off the projector
        crank the volume up|pull up the video feed|boil the kettle|let the dog out|start the hot tub
        ring the buzzer|show me the garden|open the roof|save a note|post the update|answer the call
        warm the house to 68|cancel the ticket|buy the groceries|move the car|book a dentist visit
        have the vacuum clean the bathroom|print my shopping list|get me my boarding pass
        close the vents|pull up today's headlines|shut down the router|notify the office
        announce happy birthday|change the thermostat|save the recipe|share my contact details
        find my headphones|make a drawing of Mars|change the bulb to amber|delete the album
        pause the timer|turn off the radio|mute the kitchen|send the message|find a train home
    """)
    states = lines("""
        the dog is outside|there are no meetings|the store is still open|the car needs it
        I get another message|the temperature is above freezing|Jane leaves|the room is dark
        there is a problem|the gate is closed|someone arrives|it's already done|we have time
        everybody is downstairs|the family is awake|the garage is occupied|it gets windy
    """)
    for t in turns():
        yield t.text, bool({"multiple", "conditional"}.intersection(t.tags))
    for action in actions:
        for state in rng.sample(states, 6):
            join = rng.choice([" if ", " only when ", " as soon as ", " unless ", " once ", " only if "])
            yield action + join + state, True
            yield rng.choice(["if ", "unless ", "when "]) + state + ", " + action, True
            # Asking whether a state is true is a single lookup.
            yield rng.choice(["let me know if ", "check whether ", "do you know if ", "tell me if "]) + state, False
        for prefix in ("please ", "would you ", "", "hey tater "):
            yield prefix + action, False
        for other in rng.sample(actions, 4):
            yield action + rng.choice([" then ", " and ", " and also ", ", after that "]) + other, True
    for t in turns():
        if t.target is not None:
            state = rng.choice(states)
            yield t.text + " if " + state, True
            yield "if " + state + " " + t.text, True
            yield "when " + state + " " + t.text, True
            yield t.text + " when " + state, True
            yield t.text, False
            yield "hey assistant " + t.text, False
    # Contrast arguments specifying the task with adjacent actions.
    for entity in ["desktops", "sensors", "albums", "artists", "cities", "players", "teams", "cameras"]:
        for qualifier in ["inside and outside", "upstairs and downstairs", "in my home and office"]:
            yield f"compare the {entity} {qualifier}", False
    for event in ("train", "concert", "game", "talk", "event", "birthday", "flight", "lesson"):
        for pattern in ("when is the next {}", "when will the {} start", "do you know when my {} is",
                        "when can I expect the {}", "when does the {} end"):
            yield pattern.format(event), False
    for song in ["rock and roll", "I wonder if", "When We Were Young", "The Lion and the Lamb"]:
        for prefix in ("play ", "put on ", "find the song ", "look up the lyrics for "):
            yield prefix + song, False
    for unit in ("hours", "minutes", "seconds"):
        for n in ("5", "a few", "ten", "forty", "90", "twenty two", "three hundred"):
            yield f"set a timer for {n} {unit}", False
            yield f"start a countdown of {n} {unit} for my tea", False
