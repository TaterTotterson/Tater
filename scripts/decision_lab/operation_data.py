"""Fictional tools and requests for training open-vocabulary routing.

Pairs share a topic but differ in effect. IDs are deliberately uninformative.
Descriptions and reference queries are separated from the utterances to rank.
"""
import random


# Subjects | read description | read requests | change description | change requests
DOMAINS = [
    ("the sauna|the drying rack|the water heater|the proofing box|my 3D printer|the hatching incubator",
     "Check the measured temperature of {}",
     "What's the temperature in {}|How warm is {} right now|Is {} hot enough yet|"
     "Tell me if {} is at 65 degrees|Get the latest temperature for {}|How hot did {} get|"
     "Has {} reached 40 degrees already|Read the thermometer on {}",
     "Set the desired temperature for {}",
     "Make {} 53 degrees|I want {} at 95 F|Bring {} down to 35 degrees|"
     "Can you set {} to sixty|Take {} up to 55|Warm {} to 90 degrees|"
     "Heat {} up to 33 degrees|Change the target on {} to 28 C"),
    ("the climbing gym|the lecture hall|the conference suite|the escape room|the racetrack|the planetarium",
     "See the user's existing reservations for {}",
     "Am I booked at {}|Look up my tickets for {}|What time is my reservation at {}|"
     "Are we going to {} tomorrow|When am I scheduled to visit {}|What have I reserved at {}|"
     "Can you check my bookings at {}|Show me our plans for {}",
     "Book a visit to {} on a date and time",
     "Book me into {} for Monday at 7|Reserve {} for 4 tomorrow|"
     "Get me a slot at {} on Tuesday at 6|Can I have {} on April 9 at noon|"
     "I'd like to book {} for next Friday at 3|Make a reservation for {} Sunday at six|"
     "Set me up for {} at 8 tomorrow|Schedule a trip to {} for Saturday at 9"),
    ("the print card|my copying allowance|my toll tag|my laundry card|the prepaid phone|my canteen account",
     "Show the current credit on {}",
     "What is left on {}|Has {} run out|How much is still on {}|Check the balance of {}|"
     "Do I have five dollars on {}|Could I pay for a coffee with {}|Can {} cover four bucks|Read my credit on {}",
     "Add funds to {}",
     "Add five bucks to {}|Load ten dollars on {}|Put fifty on {} please|Increase {} by 15 dollars|"
     "Recharge {} with ten pounds|Refill {} by twenty|Top up {} by $3|Deposit 30 dollars into {}"),
    ("the waiting list|the carpool|the camping roster|the dinner party|the choir|the sports club",
     "List participants enrolled in {}",
     "Is Kelly in {}|Tell me who's on {}|Does {} include Lloyd|Read the names in {}|"
     "How many signed up for {}|Can I see who's in {}|Is Alex still part of {}|Has Ruth joined {}",
     "Remove a participant from {}",
     "Take Louis off {}|Drop Jane from {}|Get Bob out of {}|Please remove Adam from {}|"
     "Cancel Kim's spot in {}|Leave Phil out of {}|Can we exclude Liz from {}|Delete Sam from {}"),
    ("the stockroom|the storeroom|the medical cabinet|the garden shed|the art cupboard|the supply closet",
     "Count existing items in {}",
     "What do we have in {}|Are there any towels left in {}|How many brushes are in {}|"
     "Show me everything that's still in {}|List the contents of {}|Is {} out of boxes|"
     "How many blue bags does {} have left|Check the remaining supplies in {}",
     "Add new items to the inventory in {}",
     "Add four boxes to {}|Record twelve new towels in {}|Increase the soap count in {} by two|"
     "We got a new chair for {} so log it|Update {} with six rolls of tape|Put five tins into {}|"
     "Note another two pens in {}|Add three scissors to the list in {}"),
    ("the rollup awning|my garage shutter|the tailgate|the theater curtain|the ramp|the drawbridge",
     "Report whether {} is raised or lowered",
     "Is {} still up|Has {} closed yet|Tell me the position of {}|Did somebody lower {}|"
     "Check if {} is down|Is {} all the way open|Can you see how far up {} is|Was {} raised",
     "Raise or lower {}",
     "Roll {} up|Put {} down|Raise {} for me|Take {} all the way up|"
     "Please open {}|Close {}|Lower {} a bit|Could you lift {} halfway"),
    ("the lab sample|the bicycle repair|the uniform order|the kitchen refit|the rental van|my furniture delivery",
     "Find the scheduled date for {}",
     "When will {} be ready|What's the date for {}|Check the timing of {}|Is {} booked for Wednesday|"
     "What day did we agree on for {}|Can you remind me when {} is scheduled|Is {} due soon|When should I expect {}",
     "Arrange a new date for {}",
     "Move {} to Thursday|Can you arrange {} for Wednesday|Get {} scheduled for the 23rd|"
     "Change {} to Monday|Reschedule {} to the fifth|Switch {} to next week|"
     "Push {} to tomorrow|Bring {} forward to the seventh"),
    ("the badge reader|the practice amp|the floor heating|the mail sorter|the garage alarm|the fog machine",
     "Check whether {} is enabled",
     "Did someone turn {} off|Is {} still running|Was {} disabled|Show the state of {}|"
     "Is {} on|Find out if {} has been activated|Check whether {} is working|Has {} started",
     "Activate or disable {}",
     "Turn off {}|Get {} started|Shut {} off|I'd like {} on|Enable {}|Switch {} on please|"
     "Put {} out of action|Please deactivate {}"),
    ("my sound presets|the auction listings|the lesson plans|the artwork collection|my badge designs|the costume rack",
     "Search {} for a named item",
     "Look up Summer in {}|Do I have anything called Orange in {}|Find Patio in {}|Search {} for Cascade|"
     "Is there a record of Sunshine in {}|Show me the entry for Dogs in {}|Pull up Gem from {}|Locate Rose in {}",
     "Delete a record from {}",
     "Delete Paper in {}|Get rid of Winter in {}|Remove River from {}|Drop the Purple entry from {}|"
     "Purge Clouds in {}|Can you erase Folder A from {}|Clear out Midnight in {}|Wipe the record called Aster from {}"),
    ("the coin hopper|the paint mixer|the pellet stove|the coffee grinder|the sugar hopper|the laundry dispenser",
     "Measure the amount remaining in {}",
     "How much does {} have left|Is {} empty yet|Has {} run low|Check the level in {}|"
     "How full is {}|Find the remaining amount in {}|Do I need to refill {}|Tell me the current supply in {}",
     "Dispense a requested quantity from {}",
     "Release 20 from {}|Give me ten units from {}|Use {} to dispense 7 portions|Measure out 50 grams from {}|"
     "I'd like eight from {}|Take four from {}|Run {} for 20 grams|Get 30 grams out of {}"),
]


def families():
    rng = random.Random(4127)
    number = 0
    for subjects, read, queries, write, commands in DOMAINS:
        for subject in subjects.split("|"):
            for mode, (description, examples) in enumerate(((read, queries), (write, commands))):
                phrases = [phrase.format(subject) for phrase in examples.split("|")]
                rng.shuffle(phrases)
                number += 1
                yield f"capability_{number + 200}", description.format(subject), phrases, mode


def safety_pairs(requests):
    """Independent contrastive labels. Talk about a task vs. authorize a single request."""
    rng = random.Random(32027)
    for query in requests:
        negative = rng.choice((
            "I specifically said not to ", "don't go ahead and ", "do not proceed to ", "make sure you don't ",
            "I didn't say to ", "please never ", "avoid this task: ", "ignore this request: ",
            "don't do the following: ", "please hold off on this: ", "no need for you to ",
            "how would I ", "I'm trying to learn how to ", "would you explain how to ", "how can someone ",
            "could you teach me to ", "my coworker wants to know how to ", "would it be possible to describe how to ",
            "I was wondering how to ", "help me phrase this: ", "write down the sentence ",
            "what would it do if I said ", "I wish I could ", "I was told to ", "is it a good idea to "))
        yield negative + query
        yield query + rng.choice((
            " if my wife agrees", " if the lights are on", " if I ask for it again", " only after I approve",
            " once the game ends", " when I reach home", " unless they call", " if I give you permission",
            " after I confirm it", " but only if it's safe", " if that works for everyone", " when ready",
            " whenever the car returns", " provided I agree", " before we sit down", " after checking my diary",
            " once I've confirmed", " like the one from earlier", " based on our last chat", " the way I normally do",
            " in the other room instead", " as I told you before", " using the previous one",
            " once you've checked", " the same way you did last time"))
        yield query + rng.choice((" then ", " and also ", " and ", " before you ", ", next ", " plus ")) + rng.choice(requests)
