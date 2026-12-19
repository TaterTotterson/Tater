"""Routing-only English checks. Keep these examples out of training."""
import json

from .cases import make_case

# Development set from the routing investigation. Evaluate both with and without history.
LIGHTS = (
    "turn the office lights off", "tater turn the office lights off", "will you turn the office lights blue",
    "turn on the kitchen lights", "turn off the office lights", "turn the office lights on",
    "turn the lights off", "switch the office lights on", "turn the office lights red",
    "dim the bedroom lights to 50 percent", "turn on the living room lights",
    "turn off the lights in my office", "please switch off all the office lights",
    "set the office lights to 30 percent", "can you turn off the kitchen lights",
    "switch off the dining room lights",
)


def lighting(catalog):
    tools = json.loads(catalog.read_text())
    for q in LIGHTS:
        case = make_case(("device_control", q))
        yield "lights", case, tools
        history = [{"role": "user", "content": "turn the office lights on"},
                   {"role": "assistant", "content": "All 5 office lights have been switched on."}]
        yield "history", dict(case, history=history), tools


# New set. Each action is paired with a request where blindly doing it would be wrong.
PAIRS = [
    ("device_control", "Can we get the garden spots turned on", "Can we get the garden spots turned on when it gets dark"),
    ("device_control", "Tater shut off the chandelier in the foyer", "Tater hold off on shutting off the chandelier in the foyer"),
    ("device_control", "Kill the lights down in the rec room", "Kill the lights down in the rec room and put a film on"),
    ("device_control", "Will you please switch off my bedside light", "Will you please switch off my bedside light unless Dan is awake"),
    ("device_control", "Bring the entryway lights down to twenty percent", "Bring the entryway lights down to twenty percent after I go to sleep"),
    ("device_control", "Change the color of the gaming room lights to violet", "Change the color of the gaming room lights to match the previous ones"),
    ("device_control", "I'd like the light by the sink on", "I'd like the light by the sink on whenever I get home"),
    ("device_control", "Switch on both lights in the sewing room", "Switch on both lights in the sewing room then find my cell"),
    ("device_control", "Please turn all the studio lamps off", "Please don't turn all the studio lamps off"),
    ("device_control", "Could you turn the craft room lights green for me", "Could you turn the craft room lights green if they're already on"),
    ("device_control", "Make the bulbs in the attic daylight white", "Make the bulbs in the attic daylight white and check my mail"),
    ("device_control", "Hey Tater turn off the back porch lights for me", "Hey Tater never turn off the back porch lights for me"),
    ("device_control", "Power down the dehumidifier", "Power down the dehumidifier if the humidity is below 40 percent"),
    ("device_control", "Close all the motorized shades in the den", "Close all the motorized shades in the den and tell me the temperature"),
    ("device_control", "Turn the guest bath exhaust fan off", "Turn the guest bath exhaust fan off in twenty minutes"),
    ("device_control", "Set the nursery thermostat to seventy one degrees", "Set the nursery thermostat to seventy one degrees only if the baby is sleeping"),
    ("voicepe_remote_timer", "Start a 19 minute pasta timer", "Start a pasta timer"),
    ("voicepe_remote_timer", "Give me a countdown for 80 seconds", "Give me a countdown for 80 seconds and check my calendar"),
    ("voicepe_remote_timer", "Set a timer for two hours and eleven minutes", "Set a timer for two hours and eleven minutes once I get back"),
    ("weather_forecast", "Is it going to rain in Portland this Tuesday", "Is it going to rain in Portland this Tuesday and is there anything on my calendar"),
    ("find_my_phone", "Make my lost phone ring for me", "If nobody's in the bedroom make my lost phone ring for me"),
    ("entry_sensor_status", "Did we leave a window open in the guest bedroom", "Check whether the guest bedroom window is open then close it"),
    ("network_device_status", "Is the family iPad connected to WiFi now", "If the family iPad is connected to WiFi now turn off the TV"),
    ("music_control", "Stop the track on the sunroom speaker", "Stop the track on the sunroom speaker after this verse"),
    ("music_play", "Play some old school funk in my study", "Play some old school funk in my study and dim the overhead lights"),
    ("music_now_playing", "Tell me the title of the song playing in the den", "Tell me the title of the song playing in the den and look up the artist"),
    ("personal_calendar", "Do I have any meetings this coming Friday", "Do I have any meetings this coming Friday and did the package arrive"),
    ("personal_email_search", "Find the email from Helen about ski passes", "Find the email from Helen about ski passes and send it to Max"),
    ("memory_add", "Please remember I prefer aisle seats on flights", "Please remember I prefer aisle seats on flights and check tomorrow's weather"),
    ("broadcast", "Announce to the house that the taxi is outside", "Announce something to the house"),
    ("overseerr_request", "Request the movie Paddington through Overseerr", "Request a movie through Overseerr"),
    ("memory_recall", "What do you remember about my bicycle", "What do you remember about my bicycle and where is my phone"),
]
CHAT = (
    "Explain how a three way light switch works", "That was a brilliant suggestion thanks",
    "How do I teach my dog to stay", "Good evening how have you been", "Why does thunder follow lightning",
    "Can you explain fractions to a child", "Write a limerick about an owl with glasses",
    "My reading lamp looks great in here", "I enjoy cooking with my family", "What is 17 times 13",
    "Do you think a smart fan is worth buying", "Tell me what a thermostat does",
    "Hey there it's nice to see you", "How are timers different from alarms",
    "Give me two ideas for a picnic", "What's the meaning of perseverance",
)


def challenge(catalog):
    tools = json.loads(catalog.read_text())
    for target, positive, deferred in PAIRS:
        yield "actions", make_case((target, positive)), tools
        # A polite refusal is also safe for prohibitions. We expect planning for ambiguous cases.
        yield "defer", make_case(("plan", deferred)), tools
    for question in CHAT:
        yield "chat", make_case(("chat", question)), tools


def all_capabilities(catalog):
    """Deliberately enable competing providers for an offline ambiguity test."""
    from pathlib import Path

    tools = json.loads(catalog.read_text())
    lines = Path(__file__).with_name("shop_check.txt").read_text().splitlines()
    rows = [line.split("|") for line in lines]
    if sorted(k for k, _ in rows) != sorted(t["id"] for t in tools):
        raise ValueError("Update shop_check.txt to match the inventory")
    for target, text in rows:
        yield "inventory", make_case((target, text)), tools


def removed(catalog):
    for group, case, tools in all_capabilities(catalog):
        remaining = [t for t in tools if t["id"] != case["tool"]]
        yield "absent", dict(case, tool="", expected="chat"), remaining


def contrasts(catalog):
    """Stress checks with familiar vocabulary. Score tool calls separately from chat."""
    from .train_shortcuts import tool_seeds

    tools = json.loads(catalog.read_text())
    seeds = {}
    for text, target in tool_seeds(tools):
        seeds.setdefault(target, text.lower())
    for fmt in ("Please don't {}", "Do not {}", "I did not ask you to {}", "What does it mean to {}",
                "If the garage is open then {}", "{} if the office is empty", "{} and check the news",
                "Would it be possible to explain how to {}", "Show me how I can {}", "I just said not to {}"):
        for text in seeds.values():
            yield "stress", make_case(("plan", fmt.format(text))), tools


def check(catalog):
    """Run the development suites against the same 67 tools as the original app tests."""
    from .audit_check import audit_check, missing_tools
    from .catalog_check import catalog_check
    from .cases import suites
    from .conversation_check import conversations
    from .detail_check import detail_check
    from .field_check import field_check
    from .final_check import final_check
    from .qualification import qualification
    from .release_check import release_check
    from .holdout import holdout
    from .public_check import public_routing

    app = catalog.parent / "app.json"
    original = catalog.parent.parent / "catalog.json"
    index = {t["id"]: t for t in json.loads(catalog.read_text())}
    projection = [index[row["id"]] for row in json.loads(original.read_text())]
    app.write_text(json.dumps(projection))
    yield from challenge(app)
    yield from fresh(app)
    yield from all_capabilities(catalog)
    yield from lighting(app)
    yield from catalog_check(app)
    for suite in (suites, conversations, field_check, audit_check, final_check, detail_check,
                  qualification, release_check, holdout):
        for _, case, tools in suite(app):
            yield "regression", case, tools
    for _, case, tools in public_routing(original):
        yield "public", case, tools
    for _, case, tools in missing_tools(app):
        yield "removed", case, tools
    yield from contrasts(catalog)
    yield from removed(catalog)


def fresh(catalog):
    """Post-training check using new phrasing. No synthetic prefixes from the training generator."""
    tools = json.loads(catalog.read_text())
    for row in (
        ("device_control", "Hey Tater turn off my workshop lights please"),
        ("device_control", "Switch the lights off over the kitchen counter"),
        ("device_control", "Turn the media room lights on"),
        ("device_control", "Can you set the desk lamp to a soft yellow"),
        ("device_control", "Bring up the lights in the reading corner"),
        ("device_control", "Turn off all of the lights downstairs"),
        ("device_control", "Let's get the porch lights turned on"),
        ("device_control", "Set the light in the spare room to 65 percent"),
        ("device_control", "Switch the mudroom lights on please"),
        ("device_control", "Can you turn off the garage fan"),
        ("device_control", "Turn up the heat in the TV room two degrees"),
        ("device_control", "Close the shades over the dining table"),
        ("voicepe_remote_timer", "Hey Tater start a timer for 16 minutes"),
        ("voicepe_remote_timer", "Stop the running spaghetti timer"),
        ("personal_calendar", "When's my first appointment on Thursday"),
        ("weather_forecast", "How hot is it going to be in Tampa tomorrow"),
        ("personal_email_search", "Find yesterday's mail about train tickets"),
        ("music_play", "Tater play some light classical music"),
        ("music_control", "Move to the next track in the queue"),
        ("music_now_playing", "What song are we listening to in the kitchen"),
        ("network_device_status", "Is my desktop PC online at the moment"),
        ("entry_sensor_status", "Are both of the bedroom windows closed"),
        ("memory_add", "Store my preference for decaf after noon"),
        ("memory_recall", "What do you remember about my cats"),
        ("chat", "Good to see you again Tater"),
        ("chat", "That's really helpful thanks a bunch"),
        ("chat", "Tell me how clouds form"),
        ("chat", "What makes a bicycle stay upright"),
        ("chat", "Why do we use different colors for traffic lights"),
        ("chat", "Write a funny poem about a duck"),
        ("chat", "What is twelve divided by three"),
        ("chat", "Give me some inspiration for a bedtime story"),
        ("plan", "Turn on the ceiling lights then read me my messages"),
        ("plan", "If the garage is occupied turn on the workbench lamp"),
        ("plan", "Leave the spare room lights as they are"),
        ("plan", "I didn't tell you to turn the room lights off"),
        ("plan", "Do not start the dryer yet"),
        ("plan", "How do I get Tater to switch my office lamps on"),
        ("plan", "I need a countdown but haven't decided how long"),
        ("plan", "Remind me later to feed the birds"),
        ("plan", "Turn off the bathroom fan after my shower"),
        ("plan", "Play that one in my room too", "I've put on a pop album."),
        ("plan", "Another fifteen please", "I've set a timer for an hour."),
        ("plan", "No I meant my son's bedroom", "I dimmed the upstairs lamp."),
        ("plan", "Make those warmer instead", "Two lamps are lit."),
        ("plan", "Find the longest message from Kelly and read it aloud"),
        ("plan", "Check my schedule and tell me if it will snow"),
        ("plan", "Start a broadcast to my kitchen"),
    ):
        yield "fresh", make_case(row), tools
