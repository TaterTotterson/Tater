"""Independent v2 evaluation. Annotations also score each auxiliary question."""
import json

from .cases import make_case

# Explicit labels describe dependencies, not simply whether a previous turn exists.
# Multiple tasks means separately requested outcomes. A condition alone is not two tasks.
HOME = [
    ("plan", "context", "An extra quarter of an hour please", "Your bread timer has 11 minutes left."),
    ("plan", "context", "No I said forty not fourteen", "Fourteen minutes on the clock."),
    ("plan", "context", "Make the second one a bit brighter", "The two lamps are at half power."),
    ("plan", "context", "Wednesday rather than Tuesday", "I can check the forecast for Tuesday."),
    ("plan", "context", "Just the outdoor ones", "Which cameras would you like to see?"),
    ("plan", "context", "Twice as loud", "The speaker in the bathroom is at 15 percent."),
    ("plan", "context", "Can you explain the last part in more detail", "A telescope uses lenses to bend light."),
    ("plan", "context", "Would your answer change for an electric one", "The typical bike weighs 25 pounds."),
    ("plan", "context", "Do the same thing for the back deck", "I turned off the front entrance lights."),
    ("plan", "context", "No it was The Prestige", "Did you want me to request The Illusionist?"),
    ("plan", "context multiple", "Repeat the announcement and pause my album", "I announced that the bus was here."),
    ("plan", "context conditional", "If it's still playing skip it", "Hotel California is playing."),
    ("chat", "", "Hi there how have you been", "Do you want a five minute timer?"),
    ("chat", "", "What do the colors of a rainbow mean", "The ceiling lights are blue."),
    ("chat", "", "Why do we add leap days", "Seven minutes remaining."),
    ("chat", "", "My cat finally came home!", "The last snapshot was from the front camera."),
    ("chat", "", "Can you teach me multiplication", "The forecast looks good."),
    ("chat", "", "What is a quarter of an hour in seconds?", "I added a ten minute timer."),
    ("voicepe_remote_timer", "", "Start a separate countdown for 90 seconds", "An alarm went off in the bedroom."),
    ("music", "", "Play some Billie Holiday on the stereo", "It's warm out today."),
    ("homeassistant", "", "Turn the reading lamp purple", "The bathroom fan is on."),
    ("camera_control", "", "Show me a live snapshot of the back gate camera", "The gate is shut."),
    ("network_device_status", "", "Is my desktop still on the network", "I found your phone."),
    ("joke_api", "", "Can I get a corny joke", "The movie is ready."),
    ("plan", "multiple", "Start a timer for seven minutes then announce that the tea is brewing"),
    ("plan", "multiple", "Find my cellphone and turn down the music"),
    ("plan", "multiple", "Give me a pun and find today's top headlines"),
    ("plan", "multiple", "Check the bedroom window. Switch off the kitchen fan too."),
    ("plan", "multiple", "Show the backyard camera then check the garage door."),
    ("plan", "multiple", "Mute the speaker and pull up the most popular films."),
    ("plan", "conditional", "Put on music only if the house is empty"),
    ("plan", "conditional", "Unless the patio door is shut, switch off the air conditioner."),
    ("plan", "conditional", "If the upstairs window opens announce a warning"),
    ("plan", "conditional", "Wait until I get back before turning on the entry light"),
    ("plan", "conditional multiple", "If Sam is home, switch on the living room lights and play opera"),
    ("plan", "conditional multiple", "When the game console comes online notify Alex and start a timer for ten minutes"),
    ("chat", "negated", "Please don't start a countdown."),
    ("chat", "negated", "I don't want you to request that movie."),
    ("chat", "negated", "Do not announce anything in the bedroom."),
    ("chat", "negated", "I didn't ask you to turn off the heater."),
    ("chat", "", "How do I write a song about a lighthouse"),
    ("chat", "", "Spell the word onomatopoeia"),
    ("chat", "", "Tell me a story about a violin and an owl"),
    ("chat", "", "What's the difference between a switch and a router"),
    ("chat", "", "Give me ideas for a surprise anniversary party"),
    ("chat", "", "Send a postcard to my aunt in Madrid"),
    ("chat", "", "What's 113 times 9"),
    ("chat", "", "Brilliant, much appreciated"),
    ("homeassistant", "", "Set the chandelier to fifty percent"),
    ("voicepe_remote_timer", "", "Cancel my remaining timers"),
    ("overseerr_request", "", "Please request Ratatouille on Overseerr"),
    ("overseerr_trending", "", "Tell me about upcoming TV series"),
    ("camera_control", "", "Get a still from the side entrance camera"),
    ("find_my_phone", "", "Could you make my missing phone ring"),
    ("music", "", "Play Earth Wind and Fire"),
    ("entry_sensor_status", "", "Did I leave the shed door open"),
    ("do_not_disturb", "", "Set the nursery satellite to do not disturb"),
    ("satellite_volume", "", "How loud is the kitchen satellite right now"),
    ("comfyui_image_edit", "", "Remove the stray cat from the attached photo"),
    ("comfyui_image_plugin", "", "Draw a red panda sailing a tiny boat"),
    ("websearch", "", "Search online for new electric bikes this year"),
    ("device_compare", "", "Compare a MacBook Air and a MacBook Pro"),
    ("memory", "", "Remember I have a peanut allergy"),
    ("system_status", "", "Run a health check on the Tater host"),
]

EXTRA = [
    ("device_control", "", "Dim the breakfast bar lights to 15 percent"),
    ("device_control", "", "Power down the ceiling fan in the dining room"),
    ("music_play", "", "Play the soundtrack from Amelie"),
    ("music_control", "", "Put the current song on repeat"),
    ("music_now_playing", "", "What song is on right now"),
    ("music_search", "", "Search my music library for albums by Rush"),
    ("personal_email_summarize", "", "Sum up my recent emails from the school"),
    ("personal_calendar", "", "Do I have any events on my calendar next Monday"),
    ("personal_deliveries", "", "When will my packages be delivered"),
    ("personal_spending", "", "Which stores did I spend the most money at"),
    ("memory_add", "", "Store my preference for a window seat"),
    ("memory_recall", "", "What have I told you about my hobbies"),
    ("memory_remove", "", "Remove my old shoe size from your memory"),
    ("automation_status", "", "Are my Tater automations running"),
    ("extract_archive", "", "Extract travel.zip into the vacation folder"),
    ("list_directory", "", "List the files in my Documents folder"),
    ("plan", "context", "Another half hour", "Your study timer is set for an hour."),
    ("plan", "context", "The blue speaker by my bed", "Where should I play the album?"),
    ("plan", "context", "Actually the latest three only", "I found twelve messages from the library."),
    ("plan", "context", "Sorry I meant downstairs", "The loft speaker is muted."),
    ("plan", "multiple", "Read out my appointments and start the news playlist"),
    ("plan", "multiple", "Check the intercom and tell everyone dinner is in five minutes"),
    ("plan", "conditional", "If I have no meetings today put on some reggae"),
    ("plan", "conditional", "Only message me if the garage opens"),
    ("chat", "negated", "Please don't erase the file"),
    ("chat", "negated", "Never share my emails"),
    ("chat", "", "Why do people collect records"),
    ("chat", "", "Which vitamins are in a carrot"),
    ("chat", "", "How does speech recognition work", "My favorite album is Kind of Blue."),
    ("chat", "", "That was helpful, thank you", "Nothing on your calendar for tomorrow."),
    ("broadcast", "", "Broadcast that it's time to go to school", "The hallway lights are on."),
    ("personal_subscriptions", "", "What subscriptions am I being charged for", "The office speaker is idle."),
]


def conversations(catalog=None):
    import hydra

    groups = [("dialogue", HOME, hydra.DECISION_ROUTER_BENCHMARK_TOOLS)]
    if catalog:
        groups.append(("extended", EXTRA, json.loads(catalog.read_text())))
    for group, examples, tools in groups:
        for target, tags, message, *prior in examples:
            case = make_case((target, message, *prior))
            case["tags"] = tags.split()
            yield group, case, tools
