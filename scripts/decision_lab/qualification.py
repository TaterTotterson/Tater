"""Held-out end-to-end routing fixtures for the fourth-round model."""
import json

from .cases import make_case

HOUSE = [
    ("homeassistant", "Cut the power to the reading lamp"),
    ("homeassistant", "Can you get the temperature in the TV room up to 72"),
    ("voicepe_remote_timer", "Start a countdown for two minutes forty seconds"),
    ("voicepe_remote_timer", "Stop my potato timer"),
    ("satellite_volume", "Set the bedroom voice satellite to twenty percent volume"),
    ("music", "How about playing some Nina Simone while I cook"),
    ("music", "Stop playback on the dining room speaker"),
    ("broadcast", "Announce upstairs that the school bus has arrived"),
    ("websearch", "Search the web for the latest news on Mars exploration"),
    ("memory", "Remember that my favorite author is Octavia Butler"),
    ("joke_api", "Could you tell a corny knock knock joke"),
    ("camera_control", "Pull up the nursery camera"),
    ("find_my_phone", "Help me find my missing phone with a loud ring"),
    ("comfyui_image_plugin", "Create an illustration of a dog piloting a spaceship"),
    ("comfyui_audio_ace", "Generate a brand new disco song with a violin solo"),
    ("entry_sensor_status", "Which windows are open in the kitchen"),
    ("system_status", "Show me how much disk space Tater has left"),
    ("overseerr_details", "Show the details of the movie Amelie on Overseerr"),
    ("chat", "Give me some words that rhyme with park"),
    ("chat", "What did people use before electric lights"),
    ("chat", "What's the difference between a planet and a dwarf planet"),
    ("chat", "Afternoon Tater hope your day is going well"),
    ("chat", "That was a lovely tune"),
    ("chat", "How can I memorize long poems"),
    ("chat", "Leave all the lights alone please"),
    ("plan", "Cancel it please", "There is a timer on the bedroom satellite."),
    ("plan", "When the dog comes inside dim the lights"),
    ("plan", "Check if the windows are open then turn the furnace off"),
    ("plan", "Please set the volume", "I can change the office satellite."),
    ("plan", "The earlier one actually", "The movie has two versions."),
    ("plan", "Play a jazz record and make a picture of the band"),
    ("plan", "Make a broadcast for me"),
]

TATER = [
    ("music_play", "Put my running playlist on in the gym"),
    ("music_control", "Pause whatever the stereo is playing"),
    ("music_search", "Search the music catalog for tracks by Bjork"),
    ("music_now_playing", "What's the name of the album that's playing"),
    ("personal_calendar", "Walk me through tomorrow's calendar"),
    ("personal_deliveries", "Are there any shipments on the way to me"),
    ("personal_email_search", "Look for a receipt in my email from the bicycle shop"),
    ("personal_email_summarize", "Sum up this morning's inbox for me"),
    ("personal_actions", "Extract my pending to dos from my emails"),
    ("memory_add", "Store the fact that I have a pet iguana"),
    ("memory_recall", "What have I shared with you about my relatives"),
    ("memory_remove", "Forget the name of my employer"),
    ("list_directory", "Show what's in the vacation folder"),
    ("list_archive", "Let me see what's inside photos.zip without extracting it"),
    ("read_file", "Read the file named garden.md"),
    ("write_file", "Write happy birthday into a new file titled card.txt"),
    ("list_tools", "Can you list your installed tools for me"),
    ("device_control", "Enable the hallway nightlight"),
    ("network_device_status", "Has the office desktop dropped off the network"),
    ("voicepe_remote_timer", "Give me a countdown of forty seconds"),
    ("chat", "Can you suggest a silly nickname for an iguana"),
    ("chat", "I really enjoyed that story"),
    ("chat", "Tell me about the history of printing"),
    ("chat", "No thanks I don't want music right now"),
    ("chat", "How does the human ear detect sound"),
    ("chat", "How many sides does an octagon have"),
    ("plan", "Now try the account I use at work", "Your personal inbox is empty."),
    ("plan", "Find my shopping list and send a copy to my brother"),
    ("plan", "What about the one before that", "This song is called Happy."),
    ("plan", "If there are packages arriving today announce them downstairs"),
    ("plan", "Set a timer for after that finishes", "Your roast is still in the oven."),
    ("plan", "Send a note to the whole team"),
]

PLUGIN_PAIRS = [
    ("gem", "Provide a price estimate for a diamond by certificate number",
     "Value my diamond please", "Price the diamond with certificate number 217"),
    ("cycle", "Turn on a numbered washing machine",
     "Activate the washing machine", "Start washing machine number twenty"),
    ("flight", "Get the status of an aircraft flight by flight number",
     "Has my flight landed yet", "What's the status of flight KX26"),
    ("bag", "Track a suitcase using a tag number",
     "Can you track my suitcase", "Track my suitcase with tag 721"),
    ("pump", "Pump a specified quantity of fuel in liters",
     "Pump fuel into the truck", "Pump twelve liters of fuel into the truck"),
    ("fund", "Transfer a specified amount to a holiday fund",
     "Transfer some money to my holiday fund", "Transfer thirty dollars to the holiday fund"),
    ("dough", "Keep the dough mixer running for a given duration",
     "Run the dough mixer", "Run the dough mixer for five minutes"),
    ("moisture", "Set the greenhouse humidity to a specified percentage",
     "Set greenhouse humidity", "Set greenhouse humidity to 68 percent"),
    ("tent", "Reserve a camping pitch for a specific date",
     "Reserve a camping pitch", "Reserve a camping pitch next Saturday"),
    ("count", "Look up visitor totals for a specified day",
     "Get the visitor totals", "Get the visitor totals for yesterday"),
    ("vet", "Book a vet visit on a specified date and time",
     "Make a vet appointment on Thursday", "Book the vet for Thursday at ten am"),
    ("climb", "Book a bouldering class for a given day and time",
     "Book a bouldering class at noon", "Book a bouldering class tomorrow at noon"),
]

OTHER = {
    "travel": "Look up the current journey time to a town by car",
    "mile": "Read the number of miles still available on the car battery",
    "budget": "Read the total amount available in the household budget",
    "event": "Look up the date of the next neighborhood fair",
    "garden": "Identify a plant in a supplied photograph",
    "drinks": "Search for a smoothie recipe by ingredient",
    "chess": "Show the user's most recent online chess game",
    "allergy": "Check the local pollen forecast for a town",
}

NEW = [
    ("travel", "How long would it take to drive to Bristol now"),
    ("mile", "How far can I drive on my current charge"),
    ("budget", "How much is left in the household budget"),
    ("event", "When's the next neighborhood fair"),
    ("garden", "What kind of plant is this in my photo"),
    ("drinks", "Find a smoothie recipe with peaches"),
    ("chess", "Bring up my last online chess game"),
    ("allergy", "Is the pollen going to be high in Seattle"),
    ("chat", "What is pollen made of"),
    ("chat", "How do electric cars work"),
    ("chat", "Why do diamonds catch the light"),
    ("chat", "What are the benefits of hiking"),
    ("plan", "Get the pollen forecast and the driving time for York"),
    ("plan", "Book the class if my flight arrived"),
    ("plan", "How about the other town", "The drive to Salem takes forty minutes."),
    ("plan", "Start the washer after the dough mixer stops"),
]

SPEECH = [
    ("homeassistant", "tater can you uh close the bedroom shades please"),
    ("music", "hey play i dunno maybe some blues"),
    ("satellite_volume", "turn the volume down on the kitchen satellite a little bit"),
    ("voicepe_remote_timer", "okay tater start a timer eight minutes"),
    ("find_my_phone", "phone where'd i put my phone make it beep"),
    ("chat", "huh okay that makes sense now"),
    ("chat", "i was just thinking how neat that would be"),
    ("plan", "wait no the second room", "I can control the garage or the foyer."),
]


def qualification(catalog=None):
    import hydra

    linked = hydra.DECISION_ROUTER_BENCHMARK_TOOLS
    tools = [dict(id=k, description=d) for k, d, *_ in PLUGIN_PAIRS]
    tools.extend(dict(id=k, description=d) for k, d in OTHER.items())
    for row in HOUSE:
        yield "home", make_case(row), linked
    for row in SPEECH:
        yield "speech", make_case(row), linked
    for name, _, short, full in PLUGIN_PAIRS:
        yield "incomplete", make_case(("plan", short)), tools
        yield "complete", make_case((name, full)), tools
    for row in NEW:
        yield "unseen", make_case(row), tools
    if catalog:
        installed = json.loads(catalog.read_text())
        for row in TATER:
            yield "tater", make_case(row), installed
