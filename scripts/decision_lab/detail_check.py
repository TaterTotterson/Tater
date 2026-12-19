"""Independent pairs. Each plugin has the same purpose in both versions of the request."""
from .cases import make_case

# Identifier, description, missing field, incomplete request, complete request
PAIRS = [
    ("coat", "Locate a checked coat by claim number", "identifier",
     "Tell me where my checked coat is", "Locate coat number ninety"),
    ("pad", "Unlock a numbered storage unit", "identifier",
     "Unlock the storage unit", "Unlock storage unit 832"),
    ("rail", "Find the departure platform of a train by train number", "identifier",
     "What platform does my train leave from", "What platform is train eleven leaving from"),
    ("repair", "Check a repair by its work order ID", "identifier",
     "How is my repair going", "Check repair ID X719"),
    ("recall", "Remove a numbered entry from the raffle", "identifier",
     "Remove a raffle entry", "Remove raffle entry 27"),
    ("lane", "Show the speed of a runner by bib number", "identifier",
     "How fast is the runner going", "How fast is runner 22 going"),
    ("cash", "Donate a specified amount to the museum fund", "quantity",
     "Donate to the museum fund", "Donate fifty dollars to the museum fund"),
    ("flour", "Measure out a quantity of baking flour in grams", "quantity",
     "Measure out some baking flour", "Measure out 225 grams of baking flour"),
    ("bed", "Run a massage chair for a requested duration", "quantity",
     "Start the massage chair", "Start the massage chair for nine minutes"),
    ("bottle", "Pour a specified amount of drinking water", "quantity",
     "Pour me some drinking water", "Pour half a liter of drinking water"),
    ("heat", "Set the incubator temperature in degrees", "quantity",
     "Adjust the incubator temperature", "Set the incubator to 37 degrees"),
    ("credits", "Move a given amount of game credits to savings", "quantity",
     "Move some game credits into savings", "Move 73 game credits into savings"),
    ("lab", "Book the sound booth for a date and time", "date",
     "Reserve the sound booth at three pm", "Reserve the sound booth on Monday at three pm"),
    ("trainer", "Schedule piano coaching for a specified day and time", "time",
     "Schedule piano coaching on Tuesday", "Schedule piano coaching Tuesday at 6 pm"),
    ("sail", "Register a sailboat for a given date", "date",
     "Register my sailboat", "Register my sailboat for Thursday"),
    ("drill", "Set up a practice drill for a specified time today", "time",
     "Set up a practice drill for today", "Set up a practice drill for today at noon"),
    ("bridge", "Look up planned bridge closures on a specific day", "date",
     "Check the bridge closure schedule", "Any bridge closures tomorrow"),
    ("salon", "Book a haircut for a given day and time", "time",
     "Book a haircut next Friday", "Book a haircut next Friday at four"),
]

# Requests to read a value should not be treated as requests to supply that value.
READS = [
    ("rolls", "Check the number of paper rolls left", "How many paper rolls are left"),
    ("tax", "Read the amount of tax owed", "What's the tax amount due"),
    ("release", "Get the release date of a movie", "When did Jaws come out"),
    ("hours", "Get the closing time of a venue", "When does city hall close"),
    ("trip", "Estimate journey duration to a given city", "How long to drive to Denver"),
    ("bath", "Read current hot tub water temperature", "How hot is the hot tub"),
    ("inlet", "Read how much water remains in the tank", "How full is my water tank"),
    ("rate", "Read the current interest rate as a percentage", "What's the current interest rate"),
    ("open", "Show the time of sunrise at home", "When is sunrise at home"),
    ("hold", "Get next available appointment date", "When is the next available appointment"),
    ("pin", "Read the printer's serial number", "Please tell me the printer serial number"),
    ("level", "Show current volume in the reservoir", "What's the reservoir level"),
]


def detail_check(catalog=None):
    tools = [dict(id=name, description=desc) for name, desc, *_ in PAIRS + READS]
    for name, _, _, incomplete, complete in PAIRS:
        yield "incomplete", make_case(("plan", incomplete)), tools
        yield "complete", make_case((name, complete)), tools
    for name, _, message in READS:
        yield "read", make_case((name, message)), tools
