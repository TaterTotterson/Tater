"""Second synthetic set, written after freezing the MiniLM candidate. For evaluation only."""
import json

from .cases import make_case


FRESH_TOOLS = {
    "bluejay": "Read local air quality, particulate matter and pollution by city.",
    "pollen": "Get today's allergy index and dominant pollen by location.",
    "harbor": "Show today's high and low tide times for a coastal town.",
    "ferry_board": "Look up the next ferry sailing at a terminal.",
    "pass": "Buy a single ferry ticket for a given route and departure.",
    "lost_found": "Search items handed in at a named ferry terminal.",
    "aquarium": "Read the aquarium water temperature and pH.",
    "aquarium_feed": "Dispense a named portion of food in the fish tank.",
    "pet_log": "Check when a household pet was last fed.",
    "charge_state": "Report current charge level and remaining range of the car.",
    "charge_action": "Start or stop charging the electric car.",
    "receipt": "Get the last receipt for charging the car.",
    "pv": "Show electricity produced by rooftop solar panels for a day.",
    "coin": "Toss a virtual coin once.",
    "game": "Roll dice with a specified number of sides.",
    "journal": "Add a new entry to today's diary.",
    "diary_lookup": "Search earlier diary entries by keyword.",
    "desk": "Report which desks are free at a coworking site for a date.",
    "desk_claim": "Reserve a numbered desk for a given date.",
    "desk_release": "Release a numbered desk reservation for a given date.",
}

NEW = [
    ("bluejay", "Is the air clean in Portland today?"),
    ("pollen", "How bad are allergies in Austin today?"),
    ("harbor", "When is low tide in Newport?"),
    ("ferry_board", "Next boat leaving from Pier 9 please."),
    ("lost_found", "Has anyone turned in a violin at the West ferry terminal?"),
    ("aquarium", "How acidic is the water in my aquarium?"),
    ("aquarium_feed", "Give the fish one small portion of food."),
    ("pet_log", "When did the cat last eat?"),
    ("charge_state", "How many miles can the car still go?"),
    ("charge_action", "Stop charging the car right now."),
    ("receipt", "Show my latest car charging receipt."),
    ("pv", "How much solar power did the roof generate yesterday?"),
    ("coin", "Flip a coin for me."),
    ("game", "Roll a twenty sided die."),
    ("journal", "Write in today's diary that I saw a heron on the lake."),
    ("diary_lookup", "Search my old diary for references to Rome."),
    ("desk", "Are there any free desks at Midtown tomorrow?"),
    ("desk_claim", "Book desk 16 for Wednesday."),
    ("desk_release", "Give up my reservation for desk 7 next Friday."),
    ("chat", "Does the moon cause tides?"),
    ("chat", "Help me write a convincing diary entry for a fictional knight."),
    ("chat", "I just got a new electric car!"),
    ("chat", "How could I train a cat to sit?"),
    ("chat", "I'd like a list of fun dice games."),
    ("chat", "Don't feed my fish."),
    ("chat", "No need to book a desk for me today."),
    ("chat", "Show me the humidity in the attic."),
    ("chat", "Order a taxi to the ferry terminal."),
    ("plan", "When's the next ferry from East Pier and what's the air quality there?"),
    ("plan", "Buy me a ferry ticket."),
    ("plan", "Start charging if the car is below 25 percent."),
    ("plan", "If anyone returned my wallet, get me a boat ticket for tomorrow."),
    ("plan", "Check the cat feeding log and write the result in my diary."),
    ("plan", "Cancel my desk reservation."),
    ("plan", "Check the battery before you start charging."),
    ("plan", "Actually Friday morning.", "When do you want the desk?"),
    ("plan", "The one near the door.", "Which aquarium did you mean?"),
    ("plan", "Can you do that for Miami too?", "The allergy index in Dallas is high."),
    ("charge_state", "What's the battery percentage in my car?", "Your desk has been reserved."),
    ("chat", "What makes air pollution harmful?", "Your car is charging."),
]

HOME = [
    ("homeassistant", "Could you dim the dining room lights?"),
    ("homeassistant", "Set the bedroom fan to high."),
    ("voicepe_remote_timer", "Start a 45 second timer please."),
    ("music", "Put on some eighties rock."),
    ("satellite_volume", "Set the living room satellite volume to 30 percent."),
    ("do_not_disturb", "Disable do not disturb on the office satellite."),
    ("entry_sensor_status", "Is my garage door still up?"),
    ("memory", "Remember my preferred seat is by the aisle."),
    ("overseerr_details", "Look up the plot of Arrival in Overseerr."),
    ("overseerr_trending", "What TV shows are popular this week?"),
    ("comfyui_image_video", "Animate the uploaded landscape into a short video."),
    ("comfyui_audio_ace", "Compose a funky bass instrumental."),
    ("websearch", "Look online for the latest developments in fusion power."),
    ("system_status", "Are all the Tater services healthy?"),
    ("chat", "Howdy, been a while!"),
    ("chat", "I really enjoyed the story."),
    ("chat", "Describe a solar eclipse in simple terms."),
    ("chat", "What's fifteen percent of two hundred?"),
    ("chat", "Write a thank you note to a piano teacher."),
    ("chat", "How should I clean my speaker?"),
    ("chat", "My neighbor bought a door camera today."),
    ("chat", "Cancel my dental cleaning for Monday."),
    ("chat", "Don't switch off the porch light."),
    ("plan", "Pause the music and see if anyone is home."),
    ("plan", "Dim the hallway lights if the kids are in bed."),
    ("plan", "Give me a weather report and a joke."),
    ("plan", "Set a timer for the oven."),
    ("plan", "No sorry I meant the bathroom.", "The bedroom light is now on."),
    ("plan", "Switch them all off.", "The porch lights are on."),
    ("plan", "Ten minutes longer.", "Your tea timer is set."),
]

FULL = [
    ("memory_add", "Please remember I prefer mild curries."),
    ("personal_email_summarize", "Summarize the email I got from Karen this morning."),
    ("intercom", "Open the intercom between the loft and kitchen."),
    ("music_control", "Replay the current song."),
    ("device_compare", "Compare the specs of an iPad Pro and a Surface Pro."),
    ("personal_spending", "Which merchants get most of my spending?"),
    ("chat", "Explain what a ZIP archive is."),
    ("chat", "I've always liked that melody."),
    ("plan", "Look up the latest forecast and announce it to the kitchen."),
    ("plan", "Start playing jazz when the door closes."),
]


def holdout(catalog=None):
    import hydra

    tools = [dict(id=k, description=v) for k, v in FRESH_TOOLS.items()]
    for row in NEW:
        yield "new", make_case(row), tools
    for row in HOME:
        yield "home", make_case(row), hydra.DECISION_ROUTER_BENCHMARK_TOOLS
    if catalog:
        installed = json.loads(catalog.read_text())
        for row in FULL:
            yield "full", make_case(row), installed
