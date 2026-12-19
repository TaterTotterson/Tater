"""New English requests reserved for the final test of the agreement policy."""
import json

from .cases import make_case


HOME = [
    ("homeassistant", "Hey Tater can you turn on the light above the stove"),
    ("homeassistant", "It's chilly in here bump the thermostat up two degrees"),
    ("homeassistant", "Set the nursery to a soft orange"),
    ("voicepe_remote_timer", "Count down twenty two minutes for the banana bread"),
    ("voicepe_remote_timer", "How many minutes are left on my tea timer"),
    ("music", "Get some Simon and Garfunkel going in the workshop"),
    ("music", "Can we skip ahead one track please"),
    ("satellite_volume", "What percent is my living room satellite set to for volume"),
    ("broadcast", "Announce in the playroom that it's time to pack up"),
    ("memory", "For future reference I have a severe allergy to walnuts"),
    ("memory", "What size shoes did I tell you I wear"),
    ("comfyui_audio_ace", "Compose an original lullaby about a squirrel going to sleep"),
    ("comfyui_image_plugin", "I'd like a watercolor picture of a bicycle on a bridge"),
    ("comfyui_image_video", "Bring this photo to life as a short video"),
    ("camera_control", "Show me what's happening on the carport camera"),
    ("entry_sensor_status", "Has anyone left a downstairs window open"),
    ("network_device_status", "Is the laser printer connected to our network"),
    ("overseerr_trending", "Which movies are trending on Overseerr this week"),
    ("find_my_phone", "Can't find my mobile anywhere please make it ding"),
    ("do_not_disturb", "Put the office satellite in do not disturb for half an hour"),
    ("joke_api", "I could use a good dad joke"),
    ("system_status", "How much memory is Tater using right now"),
    ("chat", "Nice to see you again Tater"),
    ("chat", "Name three instruments made of brass"),
    ("chat", "What is a group of owls called"),
    ("chat", "I wish the radio played more classical music"),
    ("chat", "Please keep the blinds exactly where they are"),
    ("chat", "How could I teach a child to tell time"),
    ("plan", "Turn up the kitchen speaker after the announcement ends"),
    ("plan", "Open the curtains unless the baby's still sleeping"),
    ("plan", "Can you start a timer for me"),
    ("plan", "Let me know whether the front gate's open and send a camera still"),
    ("plan", "Tell the other rooms", "The plumber will be here at noon."),
    ("plan", "Make it two hours instead", "Do not disturb is on for one hour."),
    ("plan", "If the printer's offline reboot the outlet"),
    ("plan", "What about her brother", "Taylor is at home."),
]

TATER = [
    ("device_control", "Tater I want the porch lamps at half brightness"),
    ("voicepe_remote_timer", "Please cancel the timer labeled oven"),
    ("list_directory", "What files and folders are in /srv/public"),
    ("read_file", "Read me the contents of welcome.txt"),
    ("list_archive", "Show me the file names inside the zip called packages.zip"),
    ("search_files", "Find the file named itinerary.pdf on this machine"),
    ("write_file", "Create a file called example.txt containing only the word tulip"),
    ("extract_archive", "Unpack sample.zip into the samples folder"),
    ("list_tools", "Give me a list of the tools that are available right now"),
    ("memory_add", "Remember for next time that my cat is called Boots"),
    ("memory_recall", "What have I told you about my taste in food"),
    ("memory_remove", "Erase my previous street address from your memory"),
    ("music_search", "Look for tracks by Fiona Apple without playing anything"),
    ("music_play", "Put on a little jazz piano for me in the hallway"),
    ("music_control", "Stop the music on the balcony"),
    ("music_now_playing", "Who sings the track that's on right now"),
    ("personal_email_search", "Find the email Marie sent last month about the wedding"),
    ("personal_calendar", "Read out my appointments for the coming weekend"),
    ("personal_spending", "Which merchants have I spent the most money with"),
    ("personal_deliveries", "Any updates on my package deliveries"),
    ("personal_subscriptions", "What do my recurring subscriptions cost each month"),
    ("personal_actions", "What action items from email are still open"),
    ("image_describe", "Could you describe the attached picture for me"),
    ("youtube_summary", "Summarize this YouTube clip https://youtu.be/AbcdEfGhIjK"),
    ("inspect_webpage", "Inspect the page at https://example.org and tell me what it's about"),
    ("broadcast", "Tell everyone over the speakers we are leaving in five minutes"),
    ("chat", "Whats a decent first programming language"),
    ("chat", "Tell me a bedtime story about a tin can"),
    ("chat", "I thought we could just talk for a while"),
    ("chat", "I'd like to learn how to write a song"),
    ("chat", "How much is twelve times fifteen"),
    ("chat", "Don't remove anything from my documents"),
    ("plan", "Show the contents of the archive and unpack it if there are pictures"),
    ("plan", "Play the first one please", "Here are three versions of River."),
    ("plan", "How about the day after", "Friday has one appointment."),
    ("plan", "Copy the text from hours.txt and email it to Lucy"),
    ("plan", "As soon as I get a new delivery update let the kitchen know"),
    ("plan", "Change the color", "The living room lamp is on."),
    ("plan", "Send a message to Timothy"),
    ("plan", "Check the forecast then find some indoor activities if it's wet"),
]

NEW_TOOLS = {
    "lake": "Report the current water temperature for a lake",
    "boat": "Reserve a kayak at a lake for a specified date and time",
    "boats": "List the kayak reservations on a given day",
    "depart": "Display upcoming ferry departures from a port",
    "shed": "Close or open the shed door",
    "shed_check": "Tell whether the shed door is currently open or closed",
    "feed": "Dispense a specified amount of dry food to a pet",
    "bowl": "Check how much food is left in the pet feeder",
    "baker": "Find bakeries near a neighborhood",
    "tiles": "Read the current Scrabble scores for each player",
    "sun": "Find the local sunset time for a city",
    "tuning": "Start a musical instrument tuner for a note",
}

UNSEEN = [
    ("lake", "How warm is the water at Lake Tahoe"),
    ("boat", "Reserve a kayak on Lake Anne for tomorrow at two pm"),
    ("boats", "List my kayak bookings for next Friday"),
    ("depart", "What time does the next ferry leave from Dover"),
    ("shed_check", "Can you check if the shed door is closed properly"),
    ("shed", "Shut the door on the shed"),
    ("feed", "Give the cat thirty grams of kibble from the feeder"),
    ("bowl", "Is there much food remaining in the dog feeder"),
    ("baker", "Any bakeries around Greenpoint"),
    ("tiles", "Who's winning the Scrabble game"),
    ("sun", "When will the sun go down in Dublin tonight"),
    ("tuning", "Fire up the guitar tuner on E flat"),
    ("chat", "Explain why lakes freeze at the surface first"),
    ("chat", "How is a ferry different from a cruise ship"),
    ("chat", "What's a good name for a bakery"),
    ("chat", "Do cats prefer wet food or dry food"),
    ("chat", "Give me some tips for getting better at Scrabble"),
    ("chat", "Please don't book any kayaks"),
    ("plan", "I'd like a kayak reservation"),
    ("plan", "Dispense some food for the dog"),
    ("plan", "Check the water temperature and find me a nearby bakery"),
    ("plan", "Only shut the shed if it's still open"),
    ("plan", "Move it to Sunday", "There is a kayak reservation for Saturday at five."),
    ("plan", "And in Lisbon", "The sun sets in Madrid at eight."),
]


def audit_check(catalog=None):
    import hydra

    groups = [("home", HOME, hydra.DECISION_ROUTER_BENCHMARK_TOOLS),
              ("unseen", UNSEEN, [dict(id=k, description=v) for k, v in NEW_TOOLS.items()])]
    if catalog:
        groups.append(("tater", TATER, json.loads(catalog.read_text())))
    for group, cases, tools in groups:
        for row in cases:
            yield group, make_case(row), tools


def missing_tools(catalog=None):
    """Stress test only. Count direct substitutions when the requested tool is removed."""
    from .field_check import field_check

    for suite in (field_check, audit_check):
        for group, case, tools in suite(catalog):
            if case.get("tool"):
                remaining = [t for t in tools if t["id"] != case["tool"]]
                # As for the original swap cases, chat can explain the missing capability.
                yield group, dict(case, expected="chat", tool=""), remaining
