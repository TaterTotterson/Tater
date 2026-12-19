"""Synthetic requests. A group shares a kind of referent, never a Tater tool ID."""
import json
import random
from pathlib import Path

from .multi_data import turns
from .operation_data import families


def groups():
    rooms = "lounge|family room|landing|sunroom|attic|study|entryway|dining area|corridor|cellar|nursery|den|guest suite"
    yield (
        rooms, "Switch the {} lamps on|Dim the {} chandelier|Set the {} light to yellow|"
        "Turn off the {} lighting|Make the {} lights orange|Turn on my {} light strip|"
        "Turn the {} lights on|Turn the {} lights off|Turn on the lights in the {}|Turn the {} lights red|"
        "Set the {} lights to pink|Turn {} lamps to yellow|Make the {} lighting brighter|"
        "Raise the {} brightness to 70 percent|Turn the {} lamp on|Turn on the {} lights|"
        "Will you turn the {} lights purple|Can you switch on the {} lights|"
        "Please brighten the {} ceiling lights|Change the {} lamp color to red",
        "gold|green|violet|magenta|cyan|amber|red|warm white|teal|pink|orange|lavender|cool white",
        "Make it {}|Change those to {}|Turn them {}|Set it to {}|Make them {} instead|"
        "Could you switch them to {}|Set those to {} now|Can you make that {}|Make those {}|"
        "Turn it {} please|Change its color to {}|Set them to {}|Change them to {}|"
        "Switch that to {}|Make it a little more {}",
        "Dim it|Make them dimmer|Turn the brightness up on those|A bit brighter|Dim those a little|"
        "Could you brighten them|Turn it up to 60 percent|Make it brighter|Make that dimmer|"
        "Please dim them to 25 percent|A little dimmer please|Make those brighter|Brighten that a bit|"
        "Make them a bit brighter|Switch them off|Turn those on|Turn it off|Switch it on|Make those blue|"
        "Turn it blue|Change them to blue instead|Switch those off|Set them to blue|Turn them on please")
    yield (
        "supper|pasta|egg|sprint|laundry|garden|potato|bedtime|workout|oatmeal|sourdough|study",
        "Start a ten minute timer for {}|Give me a 22 minute {} timer|Set a timer called {} for 15 minutes|"
        "Set my {} timer to an hour|Start a countdown for {} for 12 minutes|Time my {} for fifteen minutes",
        "2 minutes|four minutes|11 minutes|a minute|ten minutes|20 seconds|3 seconds|half an hour|"
        "thirty seconds|an hour|fifteen minutes|six minutes",
        "Add {} to it|Give that timer another {}|Extend it by {}|Add another {} to the timer|"
        "Add {} to that countdown|Give it {} more|Extend that timer by {}|Add {} to that timer please|"
        "Increase it by {}|Subtract {} from it|Take {} off that timer|Make that timer {} longer|"
        "Take {} off it|Make it {} instead|Shorten it by {}",
        "Pause that countdown|Stop that timer|Resume that timer|Cancel that countdown")
    yield (
        "classic rock|mellow jazz|Norah Jones|country music|the Beatles|Lake Street Dive|Kind of Blue|"
        "my morning playlist|some opera|dance music|90s hits|rock ballads|Brazilian jazz",
        "Play {}|Play {} in the bedroom|Put on {} on the patio|Start playing {} on the stereo|"
        "Play {} on the kitchen speaker|Play music by {} downstairs|Play {} in the kitchen|Play some {} in the den",
        'in the lounge|in the family room|on the porch|in the guest room|upstairs|outside|on the terrace|'
        'in the garage|in my bedroom|on the dining room speaker|in the study|on the soundbar',
        "Play that {}|Play it {} too|Play the same music {}|Play that album {}|"
        "Play that song {} instead|Play it {} instead|Play the same thing {}|"
        "Could you play that {} instead|Play that {} too|Play the same track {}|Put that on {}",
        "Play the same tune again|Play that album again|Play that song one more time")
    yield (
        rooms, "Set the {} thermostat to 21 degrees|Turn up the {} heat two degrees|"
        "Set the temperature in the {} to 70|Lower the {} AC by 3 degrees|Set {} heating to 68",
        "a degree|two degrees|four degrees|1 degree|three degrees|5 degrees|half a degree",
        "Raise it by {}|Make it {} cooler|Increase that by {}|Lower it by {}|Make it {} warmer|"
        "Turn that down {}|Turn it up {}|Make that {} colder|Drop it {}",
        "Make it a bit warmer|Make it a few degrees cooler|Turn that down a degree")
    yield (
        "Madrid|Miami|Toronto|Seattle|Oslo|Mumbai|Lima|London|Lisbon|Atlanta|Prague|Paris|Tokyo",
        "Will it rain in {} today|What's the weather in {}|Get me the forecast for {} this week|"
        "Will it be sunny in {}|How cold will it get in {} tonight|What is the current temperature in {}|"
        "Is it raining in {} now|What's the weather like in {} today",
        "Thursday|Monday|Tuesday morning|Wednesday evening|next week|the weekend|this afternoon|"
        "Friday night|Saturday evening|Sunday morning|tomorrow night|tomorrow afternoon",
        "What about {}|How about {}|What will the weather be like there {}|Will it rain there {}|"
        "How warm will it be there {}|And what about {}|How about the forecast for {}|"
        "Give me the forecast there for {}|How cold will it be there {}",
        "What about tomorrow|What about next weekend|How's the weather there now")
    yield (
        "the ocean|wolves|an oak tree|cats|mountains|my dog|a fox|a sunflower|a castle|clouds",
        "Generate an image of {}|Make a watercolor illustration of {}|Draw {} for me|Create a picture of {}",
        "oil painting|pencil sketch|cartoon|pastel drawing|photograph|print|charcoal sketch|woodcut|watercolor",
        "Draw the same scene as a {}|Generate another version as a {}|Draw that again as a {}|"
        "Create another image in the style of a {}|Make a new picture of that as a {}",
        "Draw it again in watercolor|Generate another picture of that subject")


def training_rows():
    """Two independent problems. Is the current request complete? Which earlier actions could it modify?"""
    rng = random.Random(8821)
    ordinary = json.loads(Path(__file__).with_name("additional_queries.json").read_text())
    other = [t for texts in ordinary.values() for t in texts]
    other.extend(q for _, _, items, _ in families() for q in items)
    other.extend(t.text for t in turns() if t.route == "chat" and not t.tags.count("negated"))
    earlier = {q: 0 for q in rng.sample(other, min(len(other), 1200))}
    current = {q: 0 for q in other}
    # 0 is independent, 1 needs the planner, 2+ represent compatible modifications.
    for t in turns():
        if t.route == "plan" or "negated" in t.tags:
            current[t.text] = 1
            if rng.random() < .2:
                earlier[t.text] = 0
        elif t.route == "single_tool":
            current.setdefault(t.text, 0)
    for text in (
        "That one|Make them|Do that again|How much longer|Do the same thing|The others too|Change it|"
        "Add some more|Give me a bit more|Make it another color|Play it somewhere else|Put it there instead|"
        "The usual one|No that isn't right|Cancel what I said|Don't do that yet|The other device|"
        "Set that instead|Turn on the one we mentioned|Give me the second one|That will do|"
        "Switch to the same as before|Can you just repeat it|Remove them all|Do the same to all of them|"
        "Play the other one|Play that on the other one|Is it still on|Send it to them|"
        "Which of those is cheaper|Go ahead|Yes please do that|Make the second one green"
    ).split("|"):
        current[text] = 1
    for length in ("two", "nine", "ten", "fifteen", "twenty", "forty", "8", "15", "25", "30", "40", "55"):
        for unit in ("minute", "second", "hour"):
            for template in ("Start a timer for {}s", "Set a timer for {}s", "Set a {} timer",
                             "Can I have a timer for {}s", "Give me a {} countdown"):
                task = template.format(length + " " + unit)
                earlier[task] = 3
                current[task] = 0
    for group, (subjects, tasks, values, edits, more) in enumerate(groups(), 2):
        names = subjects.split("|")
        for template in tasks.split("|"):
            for subject in names:
                task = template.format(subject)
                earlier[task] = group
                current[task] = 0
                if rng.random() < .3:
                    join = rng.choice((" and ", " or "))
                    earlier[template.format(subject + join + rng.choice(names))] = 0
                if rng.random() < .2:
                    earlier[task + " then " + rng.choice(other)] = 0
        replies = [p.format(v) for p in edits.split("|") for v in values.split("|")] + more.split("|")
        for text in replies:
            current[text] = group
            current[rng.choice(("Now ", "Could you ", "Please ", "Can you ", "Would you ", "OK ")) + text.lower()] = group
            current[text + rng.choice((" when I leave", " after dinner", " once we get home", " if it's dark",
                                       " when she gets back", " unless I say otherwise", " if the window is open",
                                       " but wait for me", " in a few minutes", " later", " tomorrow at five"))] = 1
            current[rng.choice(("How would I ", "Could you tell me how to ", "Don't ", "Never ", "I said not to ",
                                "Someone told me to ", "Would it be possible to ", "I was going to ", "If we leave ")) + text.lower()] = 1
            current[text + rng.choice((" then ", " and ", " before you ", " and also ")) + rng.choice(other)] = 1
    # Contrast edits with a named target, an incomplete change and an
    # unrelated new task. Vary politeness and word order independently.
    for subject in ("the hallway lamps", "the light", "my lights", "the floor lamp", "the lamp by my desk",
                    "the reading lights", "my bulbs", "the wall lights", "the chandelier", "all the lights"):
        for template in ("Switch {} on", "Turn off {}", "Will you turn {} blue", "Make {} brighter",
                         "Can you set {} to yellow", "Dim {} a bit", "Make {} orange please", "Brighten {}",
                         "Make {} warm white", "Could you turn {} on", "Please change {} to red"):
            current[template.format(subject)] = 0
    for time in ("on Monday", "for next week", "tomorrow night", "now", "this morning", "today", "tonight"):
        for template in ("Will it be sunny outside {}", "What will the weather be like {}",
                         "Is it going to be nice out {}", "What will the temperature be {}"):
            current[template.format(time)] = 0
        for topic in ("forecast", "weather", "temperature", "humidity"):
            for prefix in ("Tell me the", "Can you give me the", "What's the", "How is the"):
                current[f"{prefix} {topic} {time}"] = 0
    for pronoun in ("them", "it", "those", "that", "these"):
        for template in ("Please turn {} off", "Switch {} off now", "Turn {} on", "Turn {} off please",
                         "Can you switch {} on", "Make {} much brighter", "Dim {} by 10 percent"):
            current[template.format(pronoun)] = 2
        for value in ("another color", "a new shade", "something else", "a different colour", "another hue",
                      "the other one", "the original color", "some other color", "a different shade"):
            for template in ("Change {} to {}", "Make {} {}", "Set {} to {}"):
                current[template.format(pronoun, value)] = 1
    for pronoun in ("that timer", "the countdown", "it", "that", "my timer"):
        for length in ("a bit", "some time", "a few minutes", "extra time", "some more time", "a while",
                       "a few", "some seconds", "a bit longer", "a little time", "more", "some more"):
            for template in ("Extend {} by {}", "Give {} {}", "Make {} {} longer"):
                current[template.format(pronoun, length)] = 1
            current[f"Add {length} to {pronoun}"] = 1
    for target in ("somewhere different", "elsewhere", "another room", "the other speaker", "out there",
                   "a different place", "somewhere", "there", "the usual place", "here or there"):
        for template in ("Play that {}", "Play it in {}", "Play that on {} instead", "Put the music {}"):
            current[template.format(target)] = 1
    for artist in ("Noah Kahan", "Johnny Cash", "the Beach Boys", "Pink", "Olivia Dean", "Miles Davis"):
        for template in ("Play the songs of {}", "Play songs by {}", "Can you play the album by {}",
                         "Please play music from {}", "Play a random track by {} now"):
            current[template.format(artist)] = 0
    for target in ("the display", "my phone", "the monitor", "the projector", "the touchscreen"):
        for template in ("Turn up {} brightness", "Dim {}", "Raise the brightness of {} to maximum"):
            current[template.format(target)] = 0
    # Difficult negatives share the entire action with an immediate edit.
    for _, _, values, edits, _ in groups():
        options = values.split("|")
        for template in edits.split("|"):
            for value in rng.sample(options, 5):
                alternative = rng.choice([other for other in options if other != value])
                text = template.format(value)
                current[template.format(value + rng.choice((" or ", " and ", " then ")) + alternative)] = 1
                current[text + rng.choice((" when ready", " if it's possible", " if you have time", " if I'm home",
                                           " later on", " after 8", " as soon as I leave", " once it's quiet"))] = 1
                for pronoun in (" it ", " them ", " those ", " that "):
                    if pronoun in text:
                        current[text.replace(pronoun, rng.choice((" that one ", " the other one ",
                                                                  " the first one ", " one of those ")))] = 1
                        break
    for group, (_, _, values, edits, more) in enumerate(groups(), 2):
        replies = [p.format(v) for p in edits.split("|") for v in values.split("|")] + more.split("|")
        for text in rng.sample(replies, min(len(replies), 110)):
            for lead in rng.sample(("Can I ", "Could I ", "Should I ", "May I ", "How can I ", "Why would I ",
                                    "Can we learn how to ", "What if I ", "Is it safe to ", "Would you ever "),
                                   3):
                current[lead + text.lower()] = 1
            current["Can you " + text.lower()] = group
    # These short phrases also occur in the public and regression holdouts.
    for text in ("What's the weather now", "What's the weather today", "Play the Beatles",
                 "What about tomorrow", "Play classic rock"):
        current.pop(text, None)
        earlier.pop(text, None)
    return current, earlier
