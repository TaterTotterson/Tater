"""Independent Tater-like requests for the larger metadata fixture."""

import json

from .cases import make_case

TATER = [
    ("voicepe_remote_timer", "Tater set a timer for four minutes and thirty seconds"),
    ("device_control", "Make the island lights a warm white please"),
    ("device_control", "Hey Tater turn off the fan in the loft"),
    ("entry_sensor_status", "Check whether the basement window is closed"),
    ("network_device_status", "Is my tablet still connected to the wireless network"),
    ("broadcast", "Announce to all rooms that we're leaving in five"),
    ("find_my_phone", "I can't find my phone. Can you ring it for me?"),
    ("music_play", "Could you put some mellow jazz on in the kitchen"),
    ("music_control", "Pause playback on my office speaker"),
    ("music_now_playing", "What artist am I listening to right now"),
    ("music_browse", "Browse the albums in Tater Tube Server"),
    ("tater_tube_play", "Play the first episode of Star Trek on Tater Tube"),
    ("overseerr_request", "Request the movie Interstellar through Overseerr"),
    ("overseerr_trending", "Which movies are trending on Overseerr"),
    ("microwakeword", "Change my local wake word to Hey Jarvis"),
    ("environment_sensors", "Which sensors have I selected in Environment Core"),
    ("personal_calendar", "Walk me through my calendar for next week"),
    ("personal_email_search", "Search my emails for the subject Project Delta"),
    ("personal_actions", "Which tasks in my email still need my attention"),
    ("personal_subscriptions", "How much are my recurring subscription charges"),
    ("memory_recall", "What did I tell you about my favorite snacks"),
    ("memory_add", "Keep in mind that my dog's name is Jasper"),
    ("memory_remove", "Forget my saved coffee preference"),
    ("list_tools", "Show me the enabled Verbas for this platform"),
    ("chat", "Hey Tater how's your day been"),
    ("chat", "Very cool thank you"),
    ("chat", "Can you teach me about the phases of the moon"),
    ("chat", "What's one quarter of eighty"),
    ("chat", "Give me three things to do on a rainy afternoon"),
    ("chat", "I'm happy the lights are fixed"),
    ("chat", "Don't start any music please"),
    ("chat", "Could you explain the difference between a router and a modem"),
    ("plan", "If the bedroom window is open switch off the heat"),
    ("plan", "Start a ten minute timer then put some blues on"),
    ("plan", "Look at today's appointments and read any matching emails"),
    ("plan", "Check whether the back door is open and send me a message if it is"),
    ("plan", "Play the same album upstairs too", "I started playing Abbey Road here."),
    ("plan", "Sorry that should have been twenty", "I set a twelve minute timer."),
    ("plan", "The one in the garage", "Which fan should I switch off?"),
    ("plan", "Yep do that", "Should I add the movie to your requests?"),
]


def catalog_check(catalog):
    if not catalog:
        raise ValueError("Catalog check requires --catalog")
    tools = json.loads(catalog.read_text())
    for row in TATER:
        yield "tater", make_case(row), tools
