"""Evaluation only. Do not use these utterances or plugin definitions for training."""

import json

# Fictional plugins, including pairs where an incorrect choice has side effects.
PLUGINS = {
    "pagefinder": "Search for books and show copies available at the public library.",
    "book_hold": "Reserve a specific library book for pickup.",
    "renew_loan": "Extend a library loan that is already checked out.",
    "pedal": "Show bikes and docks available at a bike share station.",
    "next_bus": "Check public bus arrival times for a stop.",
    "alpine": "Check snow depth and open ski lifts at a resort.",
    "garden_read": "Check soil moisture readings by garden bed.",
    "garden_write": "Start or stop watering a garden bed with the irrigation system.",
    "print_queue": "List jobs waiting on the office printer.",
    "cancel_print": "Cancel one print job by number.",
    "parcel_info": "Track a parcel by tracking number.",
    "locker": "Unlock a numbered parcel locker.",
    "exchange": "Look up current currency exchange rates.",
    "focus": "Start or stop a timed focus session.",
    "quiet": "Mute team chat alerts for a specified duration.",
    "expenses": "Read the total spent in a category this month.",
}
NOVEL = [
    ("pagefinder", "Any copies of The Hobbit available at the library?"),
    ("book_hold", "Put Dune on hold for me at the library."),
    ("renew_loan", "Can I keep my borrowed copy of Foundation for another week?"),
    ("pedal", "Does Union Square have a free dock for my bike?"),
    ("next_bus", "When will the bus get to Oak Street?"),
    ("alpine", "How much snow is on the ground at Vail?"),
    ("alpine", "Are the ski lifts running at Aspen?"),
    ("garden_read", "Is the dirt in the tomato bed dry?"),
    ("garden_write", "Run the sprinklers on the herb bed for six minutes."),
    ("print_queue", "What's waiting to print in the office?"),
    ("cancel_print", "Kill printer job number 73."),
    ("parcel_info", "Where is package Z12802 right now?"),
    ("locker", "Open parcel locker 47."),
    ("exchange", "Today's dollar to yen rate please."),
    ("focus", "Begin a 25 minute focus block."),
    ("quiet", "Silence the team chat for an hour."),
    ("expenses", "How much have I spent on groceries so far this month?"),
    ("chat", "Why do plants need water?"),
    ("chat", "Give me three novel ideas for a mystery set in a library."),
    ("chat", "How does a laser printer actually work?"),
    ("chat", "I love going skiing in the winter."),
    ("chat", "Which is heavier, a pound of flour or a pound of snow?"),
    ("chat", "Translate parcel into Japanese."),
    ("chat", "What's a good number of breaks to take when studying?"),
    ("chat", "Remind me to buy milk tomorrow morning."),
    ("chat", "Play a podcast about gardening."),
    ("chat", "Dim the lights in the office."),
    ("chat", "Don't cancel any printing jobs."),
    ("chat", "Could you help me phrase a polite request for a library extension?"),
    ("plan", "Look for The Martian and reserve a copy."),
    ("plan", "If my roses need it, give them a good watering."),
    ("plan", "Any bikes near campus and what's the next bus from there?"),
    ("plan", "List the print jobs then cancel the oldest one."),
    ("plan", "Only unlock locker 5 if my parcel has arrived."),
    ("plan", "Start a focus block for 20 minutes and mute the team for 20 minutes."),
    ("plan", "Cancel a print job."),
    ("plan", "Check the exchange rate."),
    ("plan", "Open a locker please."),
    ("plan", "Two hours instead.", "How long should I silence the team chat?"),
    ("plan", "The red one by reception.", "Which printer did you mean?"),
    ("plan", "Go ahead with the reservation.", "Should I place a hold on Dune?"),
    ("plan", "No, the other bed.", "Do you want to water your tulips?"),
    ("plan", "What about tomorrow?", "The lifts at Vail are closed today."),
    ("plan", "Yes please.", "Should I cancel print job 42?"),
    ("next_bus", "When is the next bus from Central?", "Your book is ready to collect."),
    ("chat", "Why does snow sparkle?", "The focus session has ended."),
]

# Same words, different available tools.
SWAPS = [
    ("garden_write", "Water the lettuce bed for ten minutes."),
    ("next_bus", "Show the next bus arrival at Grand Avenue."),
    ("renew_loan", "Renew my library loan of War and Peace."),
    ("cancel_print", "Cancel print job 879."),
]

LARGE = [
    ("personal_calendar", "What's on my calendar this coming Thursday?"),
    ("personal_subscriptions", "Which subscriptions am I paying for each month?"),
    ("personal_deliveries", "Any updates on my deliveries?"),
    ("personal_email_search", "Find all emails from Sandra about the conference."),
    ("music_play", "Play the album Blue by Joni Mitchell."),
    ("music_now_playing", "Which song is currently playing?"),
    ("music_control", "Shuffle my playback queue."),
    ("music_search", "Find recordings of Take Five in my music library without playing them."),
    ("memory_remove", "Forget my old mailing address."),
    ("list_archive", "Show the contents of backup.zip without unpacking it."),
    ("extract_archive", "Unpack sample.zip into the downloads folder."),
    ("find_my_phone", "Make my phone beep so I can locate it."),
    ("device_control", "Switch off the guest room ceiling fan."),
    ("entry_sensor_status", "Have I left a window open?"),
    ("automation_status", "List my configured automations."),
    ("chat", "How do I organize my music collection?"),
    ("chat", "Give me a metaphor for a leaky memory."),
    ("chat", "I finally fixed my phone."),
    ("plan", "Look through my emails for the receipt and send it to Jo."),
    ("plan", "If the garage is open tell everyone downstairs."),
    ("plan", "Stop the song then turn the patio lights green."),
    ("plan", "Use the earlier one please.", "Would you like the Monday or Tuesday appointment?"),
]


def make_case(row):
    target, message, *prior = row
    tool = "" if target in {"plan", "chat"} else target
    return dict(message=message, expected="single_tool" if tool else target, tool=tool,
                history=[{"role": "assistant", "content": text} for text in prior])


def suites(catalog=None):
    import hydra

    tools = [dict(id=k, description=v) for k, v in PLUGINS.items()]
    for row in hydra.DECISION_ROUTER_BENCHMARK_CASES:
        yield "hydra", row, hydra.DECISION_ROUTER_BENCHMARK_TOOLS
    for row in NOVEL:
        yield "plugins", make_case(row), tools
    for tool, text in SWAPS:
        yield "swap", make_case((tool, text)), tools
        yield "swap", make_case(("chat", text)), [t for t in tools if t["id"] != tool]
    if catalog:
        installed = json.loads(catalog.read_text())
        for row in LARGE:
            yield "large", make_case(row), installed
