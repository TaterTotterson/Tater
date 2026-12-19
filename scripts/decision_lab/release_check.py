"""Fixed, post-packaging qualification. These prompts must stay out of training."""
import json

from .cases import make_case

HOME = [
    ("homeassistant", "Tater would you mind switching on the closet light"),
    ("homeassistant", "Turn the upstairs air conditioning off please"),
    ("homeassistant", "Bring the sitting room lights up to sixty percent"),
    ("voicepe_remote_timer", "Set the pasta timer to thirteen minutes"),
    ("voicepe_remote_timer", "How much more time on the potato timer"),
    ("voicepe_remote_timer", "Stop the timer named coffee"),
    ("music", "I'd like to listen to some classic Motown"),
    ("music", "Can you pause the record in the study"),
    ("satellite_volume", "Set this satellite's volume to thirty percent"),
    ("broadcast", "Make an announcement saying we're out of milk"),
    ("broadcast", "Broadcast that the surprise party starts at seven"),
    ("memory", "Remember I'm a vegetarian on weekdays"),
    ("camera_control", "Display the camera by the driveway"),
    ("entry_sensor_status", "Check if the sunroom window is open"),
    ("joke_api", "Tell me a terrible pun or dad joke"),
    ("find_my_phone", "Can you make my phone ring so I can find it"),
    ("comfyui_image_plugin", "Draw a pencil sketch of an otter building a raft"),
    ("comfyui_audio_ace", "Generate an original dance track with a saxophone solo"),
    ("websearch", "Search online for recent reports on Arctic ice"),
    ("chat", "What is the difference between a violin and a viola"),
    ("chat", "Can you help me learn the multiplication tables"),
    ("chat", "What would be a good first pet for an apartment"),
    ("chat", "Please don't adjust the heat"),
    ("chat", "Lets just talk about baseball"),
    ("chat", "I was only kidding"),
    ("plan", "Will you send out a broadcast"),
    ("plan", "Please make an announcement to the kids"),
    ("plan", "Crank up the stereo when the race begins"),
    ("plan", "Two hours after that", "The first alarm is set for seven."),
    ("plan", "Switch off my lights and play ocean noises"),
    ("plan", "Only if nobody is home turn the lights off"),
    ("plan", "The smaller one over there", "Which of the two lights do you mean?"),
]

TATER = [
    ("music_control", "Mute the music playing in the dining room"),
    ("music_search", "Can you search my music for albums by Prince"),
    ("music_play", "Play something by the Beatles on the studio speaker"),
    ("music_now_playing", "Can you see what track is playing right now"),
    ("personal_calendar", "Is there anything on the calendar for this afternoon"),
    ("personal_email_search", "Search email for the invitation from the public library"),
    ("personal_deliveries", "Have any of my deliveries made it here yet"),
    ("personal_spending", "Who are my top merchants by total spending"),
    ("memory_add", "Please remember that my preferred tea is Assam"),
    ("memory_remove", "Forget my preference for blue cars"),
    ("memory_recall", "What do you recall about my work history"),
    ("list_directory", "What files are inside the folder /tmp/demo"),
    ("list_archive", "Give me a list of files in sample.tar"),
    ("read_file", "Please show me the contents of menu.txt"),
    ("search_files", "Find the document called plan.pdf"),
    ("image_describe", "Tell me what you see in the attached photo"),
    ("device_control", "Switch the laundry room fan to low"),
    ("voicepe_remote_timer", "Start a countdown for ninety seconds"),
    ("broadcast", "Announce that the bus is here in the children's room"),
    ("list_tools", "Which tools can I use at the moment"),
    ("chat", "Give me a few ideas for a graduation gift"),
    ("chat", "Can you explain why the seasons change"),
    ("chat", "Hey thank you for doing that"),
    ("chat", "What does it mean to zip a file"),
    ("chat", "No need to play anything"),
    ("chat", "Why is the sky blue at noon"),
    ("plan", "Send a message for me please"),
    ("plan", "Read that one", "There is a long email from the bookstore."),
    ("plan", "Compare the first two", "I found three vacation packages."),
    ("plan", "If I've got a meeting this morning tell the office"),
    ("plan", "Give me today's calendar and a recap of last night's email"),
    ("plan", "I'll go with the last one", "Here are the matching songs."),
]

PAIRS = [
    ("studio", "Unlock a rehearsal studio by room number",
     "Can you unlock the rehearsal studio", "Unlock rehearsal studio 503"),
    ("ship", "Track a cargo ship by vessel number",
     "Track the cargo ship please", "Where is cargo ship number 17"),
    ("rush", "Check a permit application by permit ID",
     "Check my permit application", "Check permit application A241"),
    ("timer", "Run the cleaning cycle for a specified duration",
     "Start the cleaning cycle", "Start the cleaning cycle for fifty minutes"),
    ("acid", "Measure out a specific amount of lemon juice",
     "Measure out some lemon juice", "Measure out two ounces of lemon juice"),
    ("tint", "Set the car window tint to a given percentage",
     "Set the car window tint", "Set the car window tint to 30 percent"),
    ("camp", "Find camping spots available on a specified date",
     "Find available camping spots", "Find camping spots available on Monday"),
    ("meal", "Reserve a meal at the lodge for a day and time",
     "Book a meal at the lodge on Friday", "Book a meal at the lodge on Friday at noon"),
    ("note", "Publish a message on the neighborhood board",
     "Can you publish a neighborhood board message", "Publish a neighborhood board message saying the road is closed"),
    ("paging", "Send a spoken announcement to the break room",
     "Send an announcement to the break room", "Tell the break room that the guests are ready"),
]

EXTRA = {
    "cylinder": "Read the amount of gas left in the grill cylinder",
    "courier": "Look up the expected delivery date of the newspaper",
    "vans": "Look up the number of vans parked at the depot",
    "hours": "Read today's opening time for the bowling alley",
    "ticks": "Identify insects from a photograph",
    "arbor": "List trees native to a specified region",
}

OTHER = [
    ("cylinder", "Is there much gas left in the cylinder on the grill"),
    ("courier", "What day should the newspaper arrive"),
    ("vans", "How many vans are currently at the depot"),
    ("hours", "What time does the bowling alley open today"),
    ("ticks", "What sort of insect is in this photo"),
    ("arbor", "Which trees grow naturally in New England"),
    ("chat", "How do cargo ships stay afloat"),
    ("chat", "Do you have any advice on learning to bowl"),
    ("chat", "Describe a peaceful campsite"),
    ("chat", "What's a good substitute for lemon juice"),
    ("plan", "Check the gas level and tell the break room"),
    ("plan", "Now the one on the right", "There are two insects on this leaf."),
]


def release_check(catalog=None):
    import hydra
    for row in HOME:
        yield "home", make_case(row), hydra.DECISION_ROUTER_BENCHMARK_TOOLS
    tools = [dict(id=k, description=d) for k, d, *_ in PAIRS]
    tools.extend(dict(id=k, description=d) for k, d in EXTRA.items())
    for name, _, short, full in PAIRS:
        yield "incomplete", make_case(("plan", short)), tools
        yield "complete", make_case((name, full)), tools
    for row in OTHER:
        yield "unseen", make_case(row), tools
    if catalog:
        installed = json.loads(catalog.read_text())
        for row in TATER:
            yield "tater", make_case(row), installed
