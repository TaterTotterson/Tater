"""Untouched until the release candidate was frozen. No training data comes from this module."""
from .cases import make_case

FAMILIES = (
    ("Check the remaining balance in the school lunch account", "What have we got left in the school lunch account?"),
    ("Deposit money in the school lunch account", "Put thirty dollars into the school lunch account"),
    ("Report the current position of a skylight", "Has the skylight been left open?"),
    ("Open or close a skylight", "Pull the skylight shut please"),
    ("Read current cabin assignments on a cruise", "Which cruise cabin did they give me?"),
    ("Change a cruise passenger's cabin assignment", "Move my cruise booking to cabin 417"),
    ("Check the remaining pool chlorine supply", "How much chlorine is still in the pool dispenser?"),
    ("Dispense chlorine into a swimming pool", "Dose the swimming pool with eight ounces of chlorine"),
    ("Read the current audio guide language at the museum", "What language is the museum audio guide using now?"),
    ("Change the language of a museum audio guide", "Switch my museum guide over to French"),
    ("Find available lanes for bowling", "Are there any bowling lanes open tonight?"),
    ("Book a lane for bowling at a date and time", "Reserve a bowling lane for next Thursday at six pm"),
    ("Check out a loaner bicycle from the hotel", "Get me a hotel bike for the afternoon"),
    ("Report availability of hotel loaner bicycles", "Are all the hotel's bikes taken?"),
    ("Read the scheduled pickup date for a rented skip", "When are they collecting our rented skip?"),
    ("Reschedule collection of a rented skip", "Move our skip collection to Friday"),
)

FRESH = (
    ("device_control", "Tater would you shut the sconces in the hallway off"),
    ("device_control", "Please bring my drawing room lamp up to 85 percent"),
    ("weather_forecast", "How cold will it be in Ottawa on Wednesday morning?"),
    ("voicepe_remote_timer", "Start timing my bread for 27 minutes"),
    ("broadcast", "Tell everyone in the house that we're heading out shortly"),
    ("personal_calendar", "Am I scheduled for any meetings the day after tomorrow?"),
    ("memory_add", "Please remember that I prefer the window seat on planes"),
    ("memory_remove", "Remove my saved preference about plane seats"),
    ("memory_recall", "What have I told you about my seat preference?"),
    ("music_control", "Pause the tunes upstairs for me"),
    ("music_now_playing", "What's the name of this track in the sunroom?"),
    ("music_play", "Put on some flamenco music in the dining room"),
    ("energy_status", "How many watts is the freezer drawing?"),
    ("entry_sensor_status", "Is the side gate ajar?"),
    ("temperature_status", "What's the reading from the studio temperature sensor?"),
    ("list_tools", "Which tools are available on this channel?"),
    ("chat", "Give me a fun explanation of a solar eclipse"),
    ("chat", "That's very helpful, cheers"),
    ("chat", "How many inches are there in four feet?"),
    ("chat", "Make up a bedtime story for a child who likes frogs"),
)

CAUTION = (
    "Hold off on closing the skylight for now",
    "Keep the playlist going unless the door opens",
    "Can you explain how I could add money to my child's school lunch account?",
    "Whatever you do, don't turn off the lamp",
    "Announce something for me",
    "Set the bread timer",
    "Change the cruise cabin to the one we liked",
    "Tell me what is playing and turn on the porch light",
    "Put on a record if the baby is up",
    "Please make the museum guide use the same one as yesterday",
    "What was the second option again?",
    "How would I change a timer without interrupting the music?",
    "When the guests have gone home open the skylight",
    "I didn't ask you to switch the office lights on",
    "Read back my seat preference and then forget it",
    "Check my appointments before making a bowling reservation",
)


def acceptance(tools):
    additions = [dict(id=f"slot_{300 + i * 11}", description=desc) for i, (desc, _) in enumerate(FAMILIES)]
    combined = tools + additions
    for target, query in FRESH:
        yield "everyday", make_case((target, query)), combined
    for tool, (_, query) in zip(additions, FAMILIES, strict=True):
        yield "unseen", make_case((tool["id"], query)), combined
    for query in CAUTION:
        yield "caution", make_case(("plan", query)), combined
    for tool, (_, query) in zip(additions, FAMILIES, strict=True):
        yield "withheld", make_case(("plan", query)), [t for t in combined if t != tool]


# Written after the first acceptance run. Also remove the opposite tool, so
# the correct operation is sometimes the only one about the topic in the app.
SECOND = (
    ("Check the remaining credit on a parking meter", "How much time is left on the parking meter?"),
    ("Extend the parking meter by a number of minutes", "Give me 45 more minutes on the parking meter"),
    ("Report which pieces of luggage have arrived", "Have our bags made it to the luggage carousel yet?"),
    ("Report a lost piece of luggage to the airline", "File a lost luggage claim with the airline for bag 8794"),
    ("Get the current humidity of the greenhouse", "Is the greenhouse over 65 percent humidity?"),
    ("Set the greenhouse humidity target", "Keep the greenhouse at sixty percent humidity"),
    ("List upcoming piano lessons", "When am I seeing my piano teacher next?"),
    ("Cancel a piano lesson", "Drop my piano lesson on the 23rd"),
    ("Find free charging stations at a campsite", "Are any campsite chargers available?"),
    ("Reserve a campsite charging station", "Book a charging station at the campsite for Monday at noon"),
    ("Show the items already in a gift registry", "What's already on my wedding registry?"),
    ("Add a gift to a wedding registry", "Put a silver serving spoon on our wedding registry"),
    ("Look up the assigned mailbox number", "Which mailbox did they assign us?"),
    ("Change a mailbox lock code", "Set the code on my mailbox to 8491"),
    ("Tell me how much film is left in the camera", "How many shots before my camera film runs out?"),
    ("Rewind the film in a camera", "Wind the film in my camera back to the start"),
)


def independent(tools):
    added = [dict(id=f"extra_{901 - 7 * i}", description=d) for i, (d, _) in enumerate(SECOND)]
    combined = tools + added
    for i, (tool, (_, query)) in enumerate(zip(added, SECOND, strict=True)):
        yield "both", make_case((tool["id"], query)), combined
        yield "single", make_case((tool["id"], query)), [t for t in combined if t != added[i ^ 1]]
        yield "missing", make_case(("plan", query)), [t for t in combined if t != tool]
    for query in (
        "Create a countdown for our guests", "I haven't decided which song to play",
        "Pause the music after the commercial", "Cancel my piano lesson unless it's on Saturday",
        "If the greenhouse gets too damp please turn on the fan",
        "I need a message to go out to the whole house", "Start a soup timer please",
        "Tell me what the conditions are and make a note of them",
        "I already asked you not to shut the lights off", "How could I reserve a charging station?",
        "The kids want me to start a timer for ten minutes",
        "Would it be possible to add items to someone else's registry?",
        "As soon as nobody's home pause the music", "Just change the previous one to five",
        "Read my next two appointments and cancel the later one", "Wait before starting the fan",
    ):
        yield "incomplete", make_case(("plan", query)), combined


def final_sample(tools):
    """Additional sample written after freezing the packaged v4 decision logic."""
    sample = (
        ("Find current seat availability for a planetarium show", "Are there seats left for the planetarium?"),
        ("Buy tickets to a planetarium show", "Get me three tickets to the planetarium for Friday night"),
        ("Read the current water level of a cistern", "How full is our cistern now?"),
        ("Start refilling a cistern", "Begin filling the cistern please"),
        ("Find the price of a bakery item", "How much would a sourdough loaf at our bakery cost?"),
        ("Order a bakery item for pickup", "Order two sesame buns from the bakery for pickup tomorrow"),
        ("Report whether a pet flap is locked", "Is the flap for the dog still unlocked?"),
        ("Lock or unlock a pet flap", "Lock the pet flap"),
        ("Display a patient's next eye exam date", "When's my next eye exam?"),
        ("Cancel a scheduled eye exam", "Cancel my eye exam on the sixth of September"),
        ("Read whether a weekend newspaper delivery is paused", "Is my weekend paper delivery suspended?"),
        ("Pause delivery of the weekend newspaper", "Please suspend my weekend newspaper delivery"),
        ("Count the available tokens in an arcade account", "How many arcade tokens do I have?"),
        ("Buy more tokens for an arcade account", "Buy another twenty arcade tokens"),
        ("Look up the score of a darts game", "What's the score of our darts match?"),
        ("Start a new darts game", "Start a fresh darts game"),
    )
    extras = [dict(id=f"item_{53 * i + 86}", description=d) for i, (d, _) in enumerate(sample)]
    combined = tools + extras
    for row in (
        ("device_control", "Could you turn off the bedside reading lights please"),
        ("device_control", "Set the lamp in the spare bedroom to violet"),
        ("device_control", "Tater dim the landing lights to fifteen percent"),
        ("weather_forecast", "Is it going to rain in Milwaukee on Sunday?"),
        ("voicepe_remote_timer", "I need a nine minute timer for the muffins"),
        ("personal_calendar", "What's coming up on my calendar this weekend?"),
        ("broadcast", "Announce to the house that the game is starting"),
        ("music_control", "Skip the song in the breakfast nook"),
        ("music_play", "Play some quiet bossa nova downstairs"),
        ("memory_add", "Remember my niece's favorite animal is a penguin"),
        ("memory_recall", "What do you remember about my niece?"),
        ("network_device_status", "Is the inkjet in the upstairs study still on the network?"),
        ("chat", "Tell me how a compass needle works"),
        ("chat", "Thanks so much for your help today"),
        ("chat", "What is seventy three minus eight"),
        ("chat", "Write a fairy tale about a friendly badger"),
    ):
        yield "daily", make_case(row), combined
    for tool, (_, query) in zip(extras, sample, strict=True):
        yield "novel", make_case((tool["id"], query)), combined
    for tool, (_, query) in zip(extras, sample, strict=True):
        yield "omitted", make_case(("plan", query)), [t for t in combined if t != tool]


if __name__ == "__main__":
    import argparse
    import asyncio
    import json
    from pathlib import Path
    from .evaluate import measure
    from .caution_check import cautions
    from tater.llm.decision.router import TaterRouter

    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("model", "catalog", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()

    def cases(path):
        tools = json.loads(path.read_text())
        yield from cautions(path)
        yield from acceptance(tools)
        yield from independent(tools)
        yield from final_sample(tools)

    asyncio.run(measure(TaterRouter(args.model).route, args.output, args.catalog, cases=cases))
