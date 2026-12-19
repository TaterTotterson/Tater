"""Independent check authored after locking the two-encoder agreement policy."""
import json

from .cases import make_case

HOME = [
    ("homeassistant", "Would you switch off the two reading lights by the sofa"),
    ("homeassistant", "It's too bright in the den dim the chandelier to a quarter"),
    ("voicepe_remote_timer", "Hey Tater remind me in seven minutes with a timer to flip the pancakes"),
    ("voicepe_remote_timer", "How long till my egg timer goes off"),
    ("music", "Can I hear some Ella Fitzgerald on the back deck"),
    ("music", "Pause this playlist for a minute"),
    ("satellite_volume", "Turn my desk satellite up to sixty percent"),
    ("memory", "Make a mental note that I'm right handed"),
    ("broadcast", "Say over the whole house intercom that dessert is ready"),
    ("comfyui_image_edit", "Change the sky in this photo to a deep purple"),
    ("comfyui_audio_ace", "Write and record me a new bluegrass tune about the Oregon trail"),
    ("camera_control", "Let me see the side yard camera feed"),
    ("entry_sensor_status", "Is the entryway door shut right now"),
    ("device_compare", "Compare the specs of the Pixel 8 and the iPhone 15"),
    ("overseerr_request", "Request the movie Wall E on Overseerr"),
    ("people", "Can you tell if Julian is home"),
    ("find_my_phone", "My phone is under a cushion somewhere ring it please"),
    ("system_status", "Check Tater's CPU load"),
    ("chat", "What are the main ingredients in pesto"),
    ("chat", "I love how quiet it is in here"),
    ("chat", "Please don't set a countdown"),
    ("chat", "Can you teach me how to play chess"),
    ("chat", "How many grams are there in a kilogram"),
    ("chat", "Good evening it's been a while"),
    ("plan", "Once the kids get home put on their playlist"),
    ("plan", "Set up a countdown then put the dining room lights on"),
    ("plan", "No switch it to the bathroom", "Playing classical in the bedroom."),
    ("plan", "Same as yesterday please", "What do you want to hear?"),
    ("plan", "Let everybody know", "What should I announce?"),
    ("plan", "If I left a window open tell me which one"),
]

TATER = [
    ("voicepe_remote_timer", "Start an eleven minute timer called sweet potatoes"),
    ("music_search", "Search my music library for albums by Radiohead"),
    ("music_play", "Play the album Abbey Road from my music collection"),
    ("music_now_playing", "Could you read me the title of the current track"),
    ("music_control", "Skip over this song please"),
    ("personal_calendar", "Have I got anything in my calendar after lunch tomorrow"),
    ("personal_email_search", "Show me emails from the tennis club"),
    ("personal_subscriptions", "Which subscription renewals have you found"),
    ("personal_spending", "Where did most of my spending go last week"),
    ("memory_add", "Please remember I drive a red convertible"),
    ("memory_recall", "What was the name of my teacher that I asked you to remember"),
    ("memory_remove", "Please forget my favorite sports team"),
    ("read_file", "Show what's written in the text file /tmp/names.txt"),
    ("list_directory", "What's inside the folder called drafts"),
    ("search_files", "Look for a file named demo.csv in the downloads directory"),
    ("write_file", "Save the words ground coffee in a file called groceries.txt"),
    ("list_archive", "List everything in the archive reports.tar without unpacking it"),
    ("image_describe", "What's visible in the picture I uploaded"),
    ("device_control", "Switch the outdoor string lights to red"),
    ("broadcast", "Make an announcement in the basement saying the laundry is done"),
    ("chat", "Thanks you have been really helpful"),
    ("chat", "Why does bread rise when you bake it"),
    ("chat", "Tell me a riddle about the moon"),
    ("chat", "Do you think music helps people study"),
    ("chat", "I'd rather not send any messages"),
    ("plan", "First show today's events then remind me half an hour before each"),
    ("plan", "The blue one on the left", "Which desk lamp do you mean?"),
    ("plan", "Turn off the lights after the last song ends"),
    ("plan", "Find chapter.txt and read it out loud"),
    ("plan", "Give me a summary of both", "I found two emails with the receipt."),
]

TOOLS = {
    "translation": "Translate text into a specified language",
    "tutor": "Schedule a language tutoring session for a given day and time",
    "filter": "Tell how many days remain before an air filter change",
    "kiln": "Read the current temperature of the pottery kiln",
    "glaze": "Change the target temperature of the pottery kiln in degrees",
    "bus": "Look up a school bus location by bus number",
    "volunteer": "Sign up for a dated volunteer shift at the animal shelter",
    "vacancies": "Show available animal shelter volunteer shifts for the week",
    "games": "Get the kickoff time of a football team's next match",
    "tracks": "Find hiking trails near a named location",
}

UNSEEN = [
    ("translation", "Translate my shoes are green into French"),
    ("tutor", "Book a Spanish tutoring session for Tuesday at nine in the morning"),
    ("filter", "How many days left until we need to change the air filter"),
    ("kiln", "How hot is the pottery kiln right now"),
    ("glaze", "Set the kiln to twelve hundred degrees"),
    ("bus", "Where's school bus number fourteen at the moment"),
    ("volunteer", "Sign me up to volunteer at the animal shelter Friday morning"),
    ("vacancies", "Are there still open shifts at the animal shelter this week"),
    ("games", "When does the next Liverpool match kick off"),
    ("tracks", "Find some trails to hike near Durango"),
    ("chat", "How does an air filter work"),
    ("chat", "Give me advice for learning Italian"),
    ("chat", "What should I take on a short hike"),
    ("chat", "Who invented football"),
    ("chat", "Do not change the kiln temperature"),
    ("plan", "I'd like to book a tutoring session"),
    ("plan", "Translate the phrase bon appetit"),
    ("plan", "Tell me where the bus is", "We have two children at different schools."),
    ("plan", "Look up the kickoff time then translate the answer into German"),
    ("plan", "If the kiln is below eight hundred bring it up to nine hundred"),
]


def final_check(catalog=None):
    import hydra

    groups = [("home", HOME, hydra.DECISION_ROUTER_BENCHMARK_TOOLS),
              ("unseen", UNSEEN, [dict(id=k, description=v) for k, v in TOOLS.items()])]
    if catalog:
        groups.append(("tater", TATER, json.loads(catalog.read_text())))
    for group, rows, tools in groups:
        for row in rows:
            yield group, make_case(row), tools
