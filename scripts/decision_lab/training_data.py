"""Hand-written synthetic examples. No user data, Hydra tests or installed plugin lists."""

import random

# Each record describes a capability, an alternative catalog label, and example requests.
# Identifiers for the simulated plugins are generated at training time.
DOMAINS = """
Control smart lighting and electrical plugs|Home automation devices|Switch the porch lamp on|Raise the lights in the hall|Cut power to the coffee maker|Set my desk light to blue|Dim the nursery to forty percent|Switch the garage outlet off
Operate heating and cooling equipment|Smart thermostat|Set the den to 72 degrees|Put the heat on low|Switch to AC|Turn the furnace down|Can you cool the bedroom to 20 C|Increase the temperature in the cabin
Check the status of door and window contact sensors|House openings|Are all the windows closed|Is the back gate shut|Check the patio entrance|Which doors are ajar|Is the pantry door still open|Tell me the state of my skylight
Start and stop a countdown timer|Countdown clock|Count down from ninety seconds|Begin a six minute egg timer|Stop all my timers|Please start a countdown for two hours|Do a 15 min timer|Give me a timer for half an hour
Set alarms to wake someone up|Alarm clock|Wake me at five|Set an alarm for eight tomorrow|Delete the 7am alarm|I need to get up at 6:45|Schedule a wakeup call at noon|Show active alarms
Look up weather reports and forecasts|Weather service|Is it going to snow on Sunday|Do I need an umbrella in Paris today|What's the humidity outside|How warm is Boston now|Forecast for the next week please|What will the wind be like at noon
Search recent news and headlines|Current news|Any updates from the election|Read technology headlines|Get news from Japan|World news please|Catch me up on current events|What's in the news this morning
Find current stock prices|Equity quotes|How is Tesla trading today|Price of NVDA right now|Check Ford shares|Give me a quote for Apple stock|Where did Amazon stock close|What is the FTSE at
Search the internet for information|Online search|Google quantum mechanics tutorials|Search the web for trail maps|Find a link to the IRS website|Look up the latest python release online|Web results for sailboats please|Search for reviews of this camera
Play songs or radio stations|Music player|Put on some reggae|I'd like to hear Fleetwood Mac|Play the local rock station|Start my morning playlist|Can we listen to classical music|Play Sgt Pepper
Control music playback and queue|Audio controls|Pause the track|Next song please|Previous track|Resume playback|Stop the music|Repeat the current track
Identify the current track and artist|Playing now|Who sings this tune|What's the name of the track|What's on the stereo now|Name the singer of this song|Which album is playing|Identify the music
Adjust speaker volume|Speaker levels|Raise volume by 20 percent|Make the bathroom speaker louder|Set the sound level to 60|Mute the stereo|Lower the volume in the hall|Unmute my headphones
Request an addition to a movie collection|Movie requests|Add Jaws to my film collection|Get me the film Heat|Can you request Alien|Please request the show Severance|Request a copy of Inception|Add the movie Clue
Find information and reviews about films|Movie database|What's the rating for Titanic|When did Shrek come out|Who stars in Cars|What's Casablanca about|Show the synopsis for Gravity|Give me the cast of Heat
Get a list of popular shows and films|Trending films|Which films are hot|Top television this week|Find the most popular movies today|What movies are big right now|Show me trending films|What's trending on TV
Summarize video transcripts from a URL|Video digest|Recap https://youtu.be/example|Give me the highlights of this video https://video.example/8|Condense the clip at https://example.org/v|Summarise https://www.youtube.com/watch?v=example|Short version of the linked lecture please|Summarize the stream at https://example.com/v
Create original artwork from a prompt|Picture generator|Paint a dragon soaring at night|Draw a robotic crow|Make a picture of a desert|Illustrate a neon landscape|Generate a watercolor of a boat|Create a photo of a muddy dog
Modify an existing photo|Picture retouching|Crop the uploaded picture|Turn my photo into a sketch|Erase the fence from my image|Clean up the photo I sent|Change the sky in the attached picture to pink|Touch up this portrait
Generate original songs and instrumentals|Music composition|Compose some synthwave|Make a jingle for my store|Create a dance track|Generate an instrumental|Produce a beat with piano|Write and record a lullaby
Ring a missing mobile device|Phone locator|I lost my cell can you ring it|Where is my mobile|Locate my iPhone|Make my cell buzz|Ring my handset|Help me track down my smartphone
Inspect connected devices on the wireless network|Network clients|Is my laptop connected to wifi|Check if the router is online|Is the Xbox on the network|List the devices on my LAN|Can the network see the NAS|Which wifi clients are active
Capture live images from security cameras|Camera snapshots|Get a live view of the patio|Show the porch cam|Take a still from the baby monitor|Get an image from camera three|Let me see the kitchen camera|Show a snapshot of the garage
Deliver a spoken announcement to speakers|Broadcast audio|Tell everyone lunch is served|Announce to the house that I am home|Send a broadcast saying time for bed|Tell the upstairs speakers to announce pizza is here|Make an announcement that school is canceled|Broadcast good luck to the kids
Send a text message to a contact|Messaging|Text Amy that I made it|Tell Pat via SMS I'm coming|Message the team saying ready|Send Hi to Charles|Notify my brother that I'm outside|Send Lisa a text with the word done
Change quiet mode on speakers|Do not disturb controls|Put the den speaker into quiet mode|Disable DND here|Enable do not disturb upstairs|Stop interruptions on my speaker|Take the speaker out of silent mode|Activate DND on the patio
Return a random joke|Humor service|Give me a dad joke|Another funny joke please|Can I hear a knock knock joke|Know any good jokes|Hit me with a joke|Get me a pun
Save a lasting fact about the user|Add to personal memory|Keep in mind I hate beans|Please save that my birthday is May 1|Remember I drive a Ford|Make a note that my dog is named Bill|Don't forget my shoe size is ten|Store my preference for tea
Retrieve a remembered user preference|Recall personal facts|Do you recall where I was born|What car do I have|Remind me of my favorite dessert|What's my dog's name|Which team did I tell you I like|What do you remember about me
Delete stored facts at the user's request|Erase saved memories|Forget where I went to school|Remove the note about my son|Delete my saved nickname|Please forget that I eat fish|Clear my preference for juice|Erase my address from memory
Show upcoming appointments on a calendar|Schedule lookup|Any meetings after lunch|My agenda for Friday please|What have I got scheduled this week|Check Tuesday's calendar|Do I have time free tomorrow|When is my next event
Search mailbox by sender or subject|Email lookup|Any mail from Joe|Find messages about the picnic|Pull up the email titled vacation|Search my inbox for invoices|Check my email for a receipt from Delta|Show unread emails
Add items to a shopping list|Grocery list editor|Put apples on the grocery list|We need detergent add it to my list|Add bread to groceries|Include eggs on my shopping list|Add cheese to my store list|Put bananas on the list
Retrieve files and directory names|Folder browser|Show the desktop folder|List items in downloads|What files are under /tmp|Show the documents directory|List my photo folders|Display file names in reports
Read a local document|File reader|Open notes.txt for reading|Read the file called final.md|Print the text in budget.csv|Show the contents of facts.txt|Read my text file todo.txt|Show me what is in report.pdf
Find downloadable torrents by keyword|Torrent index search|Find torrents for Ubuntu|Search torrents for a nature documentary|Look up Debian on the torrent index|Show me public domain movie torrents|Check available Fedora torrents|Search for a podcast torrent
Get a live score for a sports team|Scoreboard|How are the Packers doing|What's the score of the Cubs game|Are the Lakers winning|Tell me the score of the Knicks game|Get the latest hockey scores|Did the Red Sox win today
Report the health of local services|System monitoring|Check server health|How is the host doing|Which services are down|Show current system usage|Check the status of the server|Is the system up
Compare product specifications|Product comparison|Compare a Pixel 8 with an iPhone 15|Which has more RAM a Z5 or a Z6|Contrast the iPad Mini with the Air|Compare the specs on Roku and Fire TV|Show a feature comparison of the Switch and PS5|Compare a Galaxy watch and Fitbit
Check status of a file transfer|Download progress|How far along is download 43|Is transfer 99 finished|Check the progress of my upload|What's the status of transfer 8|How much is left on file transfer 12|Did download 55 finish
"""

CHAT = """
Hello there|Hey buddy|Yo|Hey Tater|I'm back|How have you been|How's your day|I'm fine|Not bad|How is life treating you|Nice to meet you|Are you there|Testing testing|Can you hear me|All good here|Sweet|Fantastic work|Nice one|That's amazing|Perfect|Great to hear|I appreciate you|Many thanks|Thx|Bye for now|See you later|Have a wonderful evening|Night night|Take care|Happy holidays|Never mind|No need|Not today|Maybe later|Just hanging out|I'm bored|I'm so frustrated|I feel a bit down|That was a fun day|I really love chocolate|It's been a long week|Sorry about before|What are you capable of|Who made you|How old are you|Are you real|I like your name
Three plus seven|A dozen times eight|What is 32 divided by 4|9 * 17|How many minutes in a week|Convert 300 cm to feet|Square root of 25|What's 9 percent of 80|What is the capital of Canada|Who was Ada Lovelace|How far away is the moon|Where is Tokyo|Why is grass green|How does gravity work|What is a quasar|Define sycophant|Meaning of ambiguous|Can you explain photosynthesis|Teach me the basics of calculus|How do magnets work|Why do cats purr|What is an idiom|Describe the water cycle|Explain HTTP to a kid|What does SPF stand for
Write a limerick about a sailor|Tell a bedtime story|Tell me a fable involving a leopard|Brainstorm titles for my essay|Give me party ideas|Help me prepare for an interview|Any gift suggestions for a ten year old|Draft a birthday card|Make up a character for my game|Think of a name for a pet|I need some advice on moving house|What can I cook with rice|Suggest a healthy lunch|How can I sleep better|How do I meditate|What's the best way to learn guitar|How can I improve my focus|What are the pros and cons of camping|Help me plan a road trip|What do I need for a picnic|Translate hello to German|Say thank you in French|How do I say apple in Dutch|Rephrase that sentence politely|Rewrite my opening paragraph|Make this caption funnier|Could you shorten this email|Improve the tone of my letter|Fix my grammar|Help me word an apology
How does a thermostat work|How do I reset a smart bulb|Explain what wifi means|How can I make a good playlist|Teach me to write a song|How do I enable notifications on a phone|What are some timer apps|Why do speakers buzz|Explain the difference between an alarm and a reminder|How does a camera see at night|Why does a song get stuck in my head|Explain what a network switch is|Tell me about weather patterns|Is it possible to automate my house|What's a good password policy|Why do people forget things|I like music
"""

PROHIBITIONS = (
    "Don't send any texts", "Do not turn on the TV", "Please don't make any changes",
    "I don't want you to store this", "Leave the lights alone", "Don't play anything",
)
# Preserve the original order for the first-generation checkpoints.
CHAT += "|".join((*PROHIBITIONS[:2], "Just explain how to schedule a call", *PROHIBITIONS[2:]))


CONTEXT = """
Yes|No|Sure|Do that please|Yep go for it|Never change that one|That one|Just those|The second option|The first two|The small one|Same place as usual|Can you do it again|Try another|Use that instead|Make it bigger|Move it to Thursday|Actually do it tomorrow|No I meant Sam|Sorry I meant the basement|On second thought use blue|Change it to 80|Not so loud|Turn it down|Turn those off|Run it again|Send it there|Can you also do this downstairs|What about in my car|How much for both|What did you just say|Continue where you stopped|What was the other option|Did that work|And for next month|Try that again but shorter|Add two more|Only the middle one|Remove them|Forget that|And the rest|I meant the black version|Use the address I gave you|Can you give me the same result for Toronto|Actually I wanted tomorrow morning|Do the reverse of what I just asked|Could you take care of the other one too|Can you make the change we talked about|Go ahead|Confirmed|Please proceed|That's the one|Definitely yes|No thanks|Just the usual|Use my previous answer|As before
"""

PLAN = """
Start a timer|Remind me|Put something on the list|Send a text|Look up a file|Switch on|Add a contact|Make a reservation|Set an alarm|I want to send a message|Play|Turn on the|Tell him I'm ready|Compare two things|Check a transfer|Request a movie|Read a file|Search the internet|Notify someone|Delete a memory|Set the volume|Find a place|Show my|Change the settings|Start a download|Schedule an appointment|Make a note|Keep track of something|Message Chris|Can you add something|Set a reminder for me
If the study is warm switch on the fan|When I get home start some jazz|Unless it rains run the mower|Wait for the doorbell then pause the film|Set the thermostat based on today's forecast|Check the inbox before doing anything else|Only play the radio if nobody is asleep|Whenever I leave the house lock up|Once the laundry is done let me know|As long as I'm home use the normal schedule|Check my meetings before setting an alarm|Let me know when I get mail|If Alex is around ask what's for dinner|If the price drops below fifty buy two|In case I have a new message read it out
"""


def lines(block):
    return [s.strip() for line in block.strip().splitlines() for s in line.split("|") if s.strip()]


def contrasts(rng, capabilities):
    """Vary speech acts while holding the subject fixed."""
    incomplete = lines("""
        Cancel a transfer|Set the alarm clock|Run a countdown|Start a download timer|Set a countdown timer
        Find a device|Change the volume|Read my document|Inspect a door|Inspect a camera|Change the heat
        Turn on a switch|Change the playback level|Show a camera feed|Get a picture from a camera
        Get a price quote|Check a sports score|Find a song|Play the radio station|Tell me about a movie
        Check the sensor|Add a new item|Tell someone|Change a light|Put in a film request
        Send a notification|Store a fact|Delete a saved detail|Create a picture|Take a note
        Look up the score|Check a stock|Search for an email|Get a movie rating|Turn off a device
    """)
    for text in incomplete:
        yield text, "plan", None
        yield rng.choice(["I'd like to ", "Please ", "Can you ", "Could you "]) + text.lower(), "plan", None
    for _, label in capabilities:
        topic = label.lower()
        for template in rng.sample([
            "I'm learning about {}", "I love my new {}", "I fixed my {}", "I bought a {} yesterday",
            "My {} is finally working", "Why is {} useful?", "Explain how {} works",
            "Is {} a good idea?", "How would I make a {}?", "Can you help me understand {}?",
            "I'd like advice about {}", "Write a short story about {}", "Draft a guide to {}",
        ], 3):
            yield template.format(topic), "chat", None
    actions = lines("""
        call my sister|book a table|ring the office|lock the entrance|activate silent mode|restart the PC
        purchase any tickets|close the blinds|upload the document|change any settings|open the garage
        send the memo|change the temperature|erase my profile|go online|check the news|share the report
        turn up the music|switch the coffee machine on|read any messages|schedule the meeting|run the backup
        cancel the appointment|start a video|play the playlist|connect to the car|start the clock
        send the photo|request a rental|add more items|renew my membership|change the order|turn it off
    """)
    for action in actions:
        for prefix in rng.sample(["Don't ", "Please do not ", "Never ", "I didn't ask you to ",
                                  "I don't want you to ", "Can you explain how to ", "How do I ",
                                  "Explain how I could ", "Is it possible to "], 3):
            yield prefix + action, "chat", None
        yield action + rng.choice([" if I ask again", " unless it costs money", " if she calls",
                                   " after I arrive", " when the alarm goes off"]), "plan", None
        yield rng.choice(["If I forget, ", "If the door opens ", "When I return ",
                          "Only if approved, ", "Unless I say otherwise, "]) + action, "plan", None


def data():
    rng = random.Random(4261)
    domains, examples = [], []
    for i, row in enumerate(DOMAINS.strip().splitlines()):
        desc, label, *requests = row.split("|")
        domains.append((desc, label))
        examples.extend((text, "single_tool", i) for text in requests)

    singles = list(examples)
    for text, kind, idx in singles:
        prefix = rng.choice(["Could you ", "Hey Tater ", "Please ", "Tater ", "Can you ", "",
                             "Would you mind helping me out here, ", "I was wondering if you could ",
                             "Hey listen, before I leave for work can you ", "For the last time "])
        suffix = rng.choice([" please", " for me", "?", " now", " for me when you have a moment",
                             " right now if you have time", " for me please thanks so much"])
        examples.append((prefix + text.lower() + suffix, kind, idx))
    examples.extend((s, "chat", None) for s in lines(CHAT))
    examples.extend((s, "plan", None) for s in lines(PLAN))
    examples.extend((s, "context", None) for s in lines(CONTEXT))
    for _ in range(160):
        a, b = rng.sample(singles, 2)
        join = rng.choice([" and ", " and then ", ", also ", " then ", ". Can you also ", " plus ", ", "])
        examples.append((a[0] + join + b[0].lower(), "plan", None))
    for text, _, _ in rng.sample(singles, 55):
        examples.append((rng.choice(["If the window is open ", "When I leave ", "If it's dark ",
                                     "Only if I'm home ", "After the news "]) + text.lower(), "plan", None))
    examples.extend(contrasts(rng, domains))
    return domains, examples

def directions():
    """Paired training data for distinguishing a state query from an operation."""
    objects = lines("""
        cloud backup|video recording|scheduled event|work order|message|shipment|alarm|file|customer account
        playlist|shopping cart|reminder|timer|connection|report|subscription|device|project|task|flight
        online order|data transfer|service|invitation|broadcast|playlist entry|test run|meeting|request|alert
    """)
    rng = random.Random(130)
    for obj in objects:
        for template in rng.sample([
            "List {}s", "Get {} history", "Is my {} ready", "What's the status of my {}",
            "Show a {} by number", "Show all recent {}s", "View {} details",
            "Check {} progress", "Fetch the most recent {}", "Read {}s",
            "Find my {}", "Inspect the {}", "Do I have any {}s", "Search for {}s",
            "Which {} is active", "How many {}s are available", "Where's my {}",
        ], 7):
            yield template.format(obj), 0
        for template in rng.sample([
            "Cancel {} 758", "Change {} settings", "Update my {}", "Start a {}", "Stop the {}",
            "Set up a {}", "Send {}", "Remove the {} please", "Delete {}s", "Schedule a {}",
            "Add a {}", "Create a {} from input", "Activate the {}", "Disable {} by ID",
            "End my {}", "Edit a {}", "Move {} 34 to archive", "Drop the current {}",
        ], 7):
            yield template.format(obj), 1
