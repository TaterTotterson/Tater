"""Labeled synthetic dialogues and independent question targets. No evaluation imports."""
from dataclasses import dataclass
import random

from .training_data import CHAT, CONTEXT, PLAN, PROHIBITIONS, data, lines


@dataclass(frozen=True)
class Turn:
    text: str
    tags: tuple = ()
    target: int | None = None
    previous: str = ""

    @property
    def route(self):
        if set(self.tags).intersection({"multiple", "context", "conditional", "incomplete"}):
            return "plan"
        return "single_tool" if self.target is not None else "chat"


# Each row contains an earlier statement or question and possible replies.
DIALOGUES = """
How long should the countdown run?|Twenty five minutes|Nearly two hours|Four more minutes|Another day please|For 28 seconds
The remaining time is eight minutes.|Double it|Just five actually|No, I meant eighty|Make it shorter|A couple minutes more
I will call you at 6:30 tomorrow.|Half past nine|Make it a little later|Eight in the morning instead|Sorry next Friday|PM please
Which device do you mean?|Patio|Down in the study|The lamp over the table|My phone actually|The one nearest me
The lamps in the study are now yellow.|A darker shade|More orange|Not that color|No the guest room|The rest too please
What did you want to add to the list?|Green beans|Just some milk|Cheese crackers|Two cartons of yogurt|The usual kind
Would you like me to order the spare part?|No hold on|For sure|Yes the metal one|Check the price first|Get three
Which record by that artist did you have in mind?|The debut album|Any live recording|Something more recent|Their biggest hit|The older release
I found a few results in your inbox.|Read the last message|Only the unread ones|Anything more recent|Try a different spelling|From my boss
Where should I send the document?|To the office|Same address please|Actually nowhere|My personal account|Just to Chris
There are thunderstorms expected in Austin today.|Next week too?|How about Dallas|What if I wait until Sunday|Tomorrow morning|And in July
Which calendar are we working with?|Work|Both of them please|No use the shared one|The school calendar|Neither
What should I say in the announcement?|Lunch at noon|Come downstairs|Tell them the ride is here|Just good night|Same as yesterday
That is the reason that batteries lose energy.|Can you go over that last bit again|What causes the effect|Say it more simply|Give me another example|What if the opposite happens
I have set playback volume to 50 percent.|Higher please|Just a little quieter|Actually I said fifteen|Up another notch|Make it half
It costs thirty dollars per month.|What about annually|How much for two|I meant the family plan|Which would you pick|Can I get a discount
"""

CONDITIONS = (
    "If it gets colder ", "Whenever the door opens ", "Once I'm back ", "Only when it's sunny ",
    "Unless I'm asleep ", "Should it start to rain ", "When the party ends ", "If my son is here ",
    "As soon as the temperature drops ", "Provided you're online ", "Wait until noon and then ",
)
SUFFIXES = (" if it hasn't been done", " only if I'm not driving", " unless the game is still on",
            " when my guest arrives", " as long as nobody is here", " after the movie finishes")
NEGATIONS = ("Don't ", "Please don't ", "Do not ", "I don't want you to ", "Never ",
             "I didn't ask you to ", "I didn't say to ", "No need to ", "Please do not ", "Don't ever ")


def turns():
    rng = random.Random(6347)
    domains, examples = data()
    singles = [(text, target) for text, kind, target in examples if kind == "single_tool"]
    prior = []
    followups = []
    for row in DIALOGUES.strip().splitlines():
        previous, *replies = row.split("|")
        prior.append(previous)
        followups.extend((text, previous) for text in replies)

    def history():
        return rng.choice(prior) if rng.random() < .46 else ""

    for text, target in singles:
        yield Turn(text, target=target, previous=history())
    for text in lines(CHAT):
        tags = ("negated", "chat") if text in PROHIBITIONS else ("chat",)
        yield Turn(text, tags, previous=history())
    for _, label in domains:
        for pattern in rng.sample(("I'm reading about {}", "Explain {} in plain English",
                                   "What makes a good {}?", "I built a {}!", "Is {} a good idea?",
                                   "Why would someone use {}?", "Give me a poem about {}"), 3):
            yield Turn(pattern.format(label.lower()), ("chat",), previous=history())
    for text in lines("""
        Compare snakes and lizards|What's the difference between a tablet and a phone
        How do I make macaroni and cheese|How do I check if the light is on
        How can I tell when dinner is cooked|What's black and white all over
        Why don't fish blink|When was the telegraph invented|Why do we need timers
        What if the moon were twice as big|I like jazz and classical music|Thanks a lot
        What a beautiful day|What's two plus three|That was funny|Cool thanks|Sounds awesome
    """):
        yield Turn(text, ("chat",), previous=history())
    for text in lines(PLAN.strip().splitlines()[0]):
        yield Turn(text, ("incomplete",), previous=history())
    for text in lines(PLAN.strip().splitlines()[1]):
        yield Turn(text, ("conditional",), previous=history())
    for text in lines(CONTEXT):
        yield Turn(text, ("context",), previous=rng.choice(prior))
    for text, previous in followups:
        yield Turn(text, ("context",), previous=previous)
    for n in ("five", "twelve", "thirty", "forty five", "ten", "15", "45", "a few"):
        for unit, last in (("minutes", prior[1]), ("seconds", prior[0]), ("percent", prior[-2])):
            for pattern in rng.sample(("{} {} less", "I'd like {} {} please", "Just {} {}",
                                       "No, {} {}", "Make it {} {}", "Add {} {}"), 2):
                yield Turn(pattern.format(n, unit), ("context",), previous=last)
    # Short conversational replies and fresh tasks can both follow other requests.
    for text in rng.sample([s for s in lines(CHAT) if s not in PROHIBITIONS], 72):
        yield Turn(text, ("chat",), previous=rng.choice(prior))
    for text, idx in rng.sample(singles, 110):
        yield Turn(text, target=idx, previous=f"I just checked your {domains[idx][1].lower()}.")
    for text in lines("""
        Play Simon and Garfunkel|Play the album Brothers in Arms|Put on Kool and the Gang
        Play rock and roll|Play When I Come Around|Play If I Were A Boy
    """):
        target = next(i for i, (_, name) in enumerate(domains) if name == "Music player")
        yield Turn(text, target=target, previous=history())
    for text in lines("One hour and ten minutes|One minute and five seconds|Three hours and a half"):
        target = next(i for i, (_, name) in enumerate(domains) if name == "Countdown clock")
        yield Turn("Set the countdown timer for " + text.lower(), target=target, previous=history())

    commands = lines("""
        call my dad|change the time|start a meeting|announce dinner is ready|move the files
        turn up the sound|mute the radio|ring the bell|lock the front gate|set the alarm for six
        buy a new remote|cancel the reservation|remove my profile|check the baby camera|scan my inbox
        set the fan to low|share the picture|turn the lights green|add bread to the shopping list
        start a movie|book a ticket|send Fred an invitation|open the patio door|use the printer
        delete any messages|close the curtains|read my schedule|request a copy of Jaws
        play a podcast|set a timer for three minutes|post the update|download any videos
    """)
    for command in commands:
        for prefix in rng.sample(NEGATIONS, 4):
            yield Turn(prefix + command, ("negated", "chat"), previous=history())
    for i in range(250):
        a, b = rng.sample(commands, 2)
        if i % 3 == 0:
            a = rng.choice(singles)[0]
        join = rng.choice([" and ", " then ", " and then ", ", plus ", ". Also ", " before you ",
                           " as well as ", ", then ", ". ", " followed by ", " and please "])
        tags = ("multiple",)
        previous = history()
        if i % 5 == 0:
            a = rng.choice(CONDITIONS) + a
            tags += ("conditional",)
        elif i % 7 == 0:
            a, previous = rng.choice(followups)
            tags += ("context",)
        yield Turn(a + join + b, tags, previous=previous)
    for i in range(150):
        command = rng.choice(commands)
        tags = ("conditional",)
        previous = history()
        if i % 6 == 0:
            command = rng.choice(["do that again", "stop it", "use the first one", "keep those"])
            previous = rng.choice(prior)
            tags += ("context",)
        text = rng.choice(CONDITIONS) + command if i % 2 else command + rng.choice(SUFFIXES)
        yield Turn(text, tags, previous=previous)

    # Include terse requests that lack the object, destination or another required argument.
    for text in incomplete_commands():
        for prefix in rng.sample(("", "Please ", "Can you ", "I want to "), 2):
            yield Turn(prefix + text, ("incomplete",), previous=history())
    for text in lines(CONTEXT):
        yield Turn(text, ("context",))
    for text in lines("""
        What a great idea|Good afternoon to you|That's lovely|Nothing much|Not really|You bet
        Good job|Cheers|Thanks friend|I had such a good time|That's fantastic|You're welcome
        Not this time|Let me think about it|Good grief|You don't say|Glad to hear it
        Tell me a fact about turtles|What if Earth had no sun|How does an intercom work
        Where do penguins live|How do I start a garden|What's the best way to fix a flat tire
    """):
        yield Turn(text, ("chat",), previous=history())
    for first, _ in rng.sample(singles[:240], 130):
        second = rng.choice(singles[:240])[0].lower()
        join = rng.choice([" and ", " then ", " and also ", ". ", " plus ", " and please "])
        yield Turn(first + join + second, ("multiple",), previous=history())
    for first, _ in rng.sample(singles[:240], 70):
        yield Turn(rng.choice(CONDITIONS) + first.lower(), ("conditional",), previous=history())
    # The same short response may refer to a pending choice or just be small talk.
    for phrase in ("Sounds good", "Excellent", "Great", "Fine", "Wonderful", "Works for me"):
        for last in ("Should I send the note?", "Would you like me to switch it off?",
                     "Do you want to order the blue one?"):
            yield Turn(phrase, ("context",), previous=last)
        for last in ("How are you feeling today?", "Good to see you again.", "The update worked."):
            yield Turn(phrase, ("chat",), previous=last)

    for pattern in ("Can you {} and {}", "Please {} then {}", "Hey Tater {} and {}",
                    "Would you {} and also {}", "{} and {}", "{} and can you {}"):
        for _ in range(20):
            (a, _), (b, _) = rng.sample(singles[:240], 2)
            yield Turn(pattern.format(a.lower(), b.lower()), ("multiple",), previous=history())
    for prefix in ("Don't ", "Please don't ", "Never ", "I don't want to ", "Do not "):
        for command in rng.sample(commands, 12):
            yield Turn(prefix + command, ("negated", "chat"), previous=history())


def incomplete_commands():
    return lines("""
        check a price|start a call|put on the album|book a ride|reserve a room|cancel a reservation
        change a setting|remove the item|check my account balance|delete a document|open a file
        send a package|adjust the thermostat|start a recording|send a message to my sister
        move the appointment|cancel a payment|play the episode|place an order|send a photo
        give me directions|tell me the cost|check the score|add a reminder|upload a photo
        lock a device|run a search|switch off a smart plug|check a sensor|add to my list
        change my booking|print a document|check the schedule|buy a gift card|track a shipment
        find a video|turn the level up to|make a phone call|change my password|look up a number
    """)
