"""Training labels and synthetic examples for frequent Hydra capabilities.

The first field is the capability that supplied a training example. Alternatives
denote equivalent targets in other catalogs. The inference path never compares
a user request with an ID or a canned command.
"""
from .multi_data import turns
from .training_data import data


# Crosswalk for the earlier generic training families.
FAMILIES = {
    "Home automation devices": "device_control", "Smart thermostat": "device_control",
    "House openings": "entry_sensor_status", "Countdown clock": "voicepe_remote_timer",
    "Weather service": "weather_forecast", "Current news": "websearch",
    "Equity quotes": "websearch", "Online search": "websearch",
    "Music player": "music_play", "Audio controls": "music_control",
    "Playing now": "music_now_playing", "Speaker levels": "satellite_volume",
    "Movie requests": "overseerr_request", "Movie database": "overseerr_details",
    "Trending films": "overseerr_trending", "Video digest": "youtube_summary",
    "Picture generator": "comfyui_image_plugin", "Picture retouching": "comfyui_image_edit",
    "Music composition": "comfyui_audio_ace", "Phone locator": "find_my_phone",
    "Network clients": "network_device_status", "Camera snapshots": "camera_control",
    "Broadcast audio": "broadcast", "Messaging": "send_message",
    "Do not disturb controls": "do_not_disturb", "Humor service": "joke_api",
    "Add to personal memory": "memory_add", "Recall personal facts": "memory_recall",
    "Erase saved memories": "memory_remove", "Schedule lookup": "personal_calendar",
    "Email lookup": "personal_email_search", "Folder browser": "list_directory",
    "File reader": "read_file", "Torrent index search": "jackett_search_torrents",
    "Scoreboard": "websearch", "System monitoring": "system_status",
    "Product comparison": "device_compare", "Download progress": "premiumize_check_transfer",
}

ALTERNATIVES = {
    "device_control": ("homeassistant",),
    "weather_forecast": ("environment_conditions", "websearch"),
    "music_play": ("music",), "music_control": ("music",), "music_now_playing": ("music",),
    "memory_add": ("memory",), "memory_remove": ("memory",), "memory_recall": ("memory",),
    "send_message": ("notifications",),
    "comfyui_image_plugin": ("tater_generate_image",), "comfyui_image_edit": ("tater_edit_image",),
    "comfyui_audio_ace": ("ace_music",), "comfyui_image_video": ("tater_generate_video",),
}

# Synthetic commands cover differences between read, create, change and remove.
EXTRA = """
memory_recall|Tell me everything you've stored about me|What information do you have on my pets|What do you already know about me|What have I said about my career|Can you look in your memory for the name of my school|Did I mention my friends to you|Do you remember which instrument I play|What have I asked you to remember about my health|What do you recall about my kids|Look up my preferred restaurant in your memory|Have I ever told you how I met Jane|Which books did I say I preferred|What did I ask you to save about the cabin|Remind me what sort of flowers I like
memory_remove|Wipe my preference for electric cars|Please take my previous last name out of your records|Remove the detail about my new apartment|Can you forget the memory about John
music_control|Stop the song at the far speaker|Pause what's playing in my bedroom|Play it again from the beginning|Go to the next item in my music queue|Replay the last track|Stop the album playing in the den
music_search|Can you find this artist in Music Core|Do a music search for old blues|Look up the album in my music collection but don't start it|Look for songs in my music catalog|Return the search results for Mozart in my songs
do_not_disturb|Take the study display off of do not disturb please|Can you remove do not disturb mode on this voice device|Cancel do not disturb here|Set do not disturb mode on the outside speakers|I'd like to turn on DND for the baby's room
comfyui_image_plugin|Generate artwork of a sleepy fox|Design a new image showing a busy railway station|Can you illustrate a scene with a big round sun|Draw me an oil painting of a horse|Create a fun cartoon of my pet dog
personal_email_summarize|Catch me up on the key points from yesterday's inbox|Give me a brief overview of the messages from my boss|Summarize the emails in my account from the last week|Condense the emails from my dad
send_email|Mail a letter to my accountant|I'd like you to send an email to my landlord|Forward this by email to my school|Send a physical letter to Washington|Email a copy of the bill to Anna|Send a greeting card by post|Can you send an email to George|Reply to my dentist's email
device_control|Power on my attic fan|Cut the bathroom extractor|Stop the ceiling fan in here|Put the dining chandelier at full brightness|Raise the blinds in the sunroom|Switch the upstairs fan to low speed|Warm the living space up two degrees|Set the office LEDs green|Make it dark in the basement|Turn on my lamp and side lights|Please shut the smart outlet down
entry_sensor_status|Was the bathroom window left ajar|Is my flat's entrance closed|Which window contacts are open|Have we closed the outside doors|Are the sliding glass doors shut|Can you see if the deck door is open|Is there an open window upstairs|What's the current state of the door sensor
events_query|Check the event history for motion after midnight|What time did the kitchen door last close|Was anyone detected in the driveway yesterday|Pull the latest activity from Awareness|Show yesterday's door events|When did the window last change state
automation_status|Show status for all home automations|Did my morning routine automation fire|Which automation ran last|List the names of automations Tater has|Show me disabled automations|Find out whether the evening automation is enabled
voicepe_remote_timer|Give the potatoes twenty minutes on a timer|Put fifteen minutes on the clock|Any timers left on the speaker|How long until my pie timer goes off|Cancel the active countdown|Time my workout for 30 minutes|Start an hour and a half timer|Can I have a forty five second countdown|Set the pasta timer to eight minutes|Get rid of the kitchen timer|Tell me how much time is left on my washing timer
satellite_volume|Read the volume of the speaker in the playroom|Raise the satellite level by a notch|Is the bathroom speaker muted|Set my satellite to 15 percent volume|Bring the speaker down to a whisper|How high is the volume on this speaker
do_not_disturb|Switch the upstairs speaker to DND|Stop do not disturb on my office display|Change the dining room satellite to do not disturb mode|Are the speakers in do not disturb mode|Turn off quiet mode in the guest room|Switch off do not disturb mode on the deck|Please silence interruptions upstairs|Put this satellite in do not disturb
find_my_phone|Help me locate my mobile phone|My handset has gone missing|Can you make my Android ring|Beep my smartphone please|Any way you could locate my lost phone|Send a sound to the lost iPhone|Find my cell phone for me
network_device_status|Show the devices on our wireless access point|Can my Xbox reach the internet|Check the wifi clients|Is the TV box still connected|Does my router see my PlayStation|Show who's online on my network
camera_control|Current frame from the pool camera|Bring up the view on the front security camera|Who's standing at the side door camera|Take a new shot on camera 2|Look through the doorbell camera|Get the view from the play room cam|Get a fresh security camera picture from the back driveway
broadcast|Everyone in the house needs to hear breakfast is ready|Tell the whole house that we won|Announce good morning on the satellites|Please broadcast let's get moving|Have the bedroom speaker say class starts soon|Make every room announce that it's late|Send an announcement to the lounge saying top of the morning
intercom|Start a two way call with the bedroom|Can I talk to the garage on intercom|Intercom from my study to the front room|Connect this room's intercom to the basement|Open a voice link to the den|Stop the current intercom session|Let me speak over the intercom to the nursery
microwakeword|Switch the speaker wake word to computer|Show wake words available locally|What wake phrases can I pick|Set my micro wake word to Jarvis|Change which local word wakes you up
environment_sensors|List my temperature sensor sources|Show me which environmental providers are set up|Where are the humidity readings coming from|What sensors are configured for the weather station|List every device in Environment Core
music_play|Give me a little jazz|I feel like hearing Beethoven|Put some classic soul on the patio|Let's hear the Beatles|Play the new album by Taylor Swift|Can you put some blues on in here|I want to listen to the Clash|Play a track from Abbey Road|Let me listen to Stevie Wonder|Start a playlist for running|Play the song When Doves Cry|Put on some eighties pop|Can we hear some slow songs in the study
music_control|Toggle shuffle|Pause music in the den|Go forward a song|Skip to the next track|Stop playing that song|Rewind the queue to the previous track|Unshuffle the queue|Play the current track again|Repeat one song|Disable repeat|Mix up the current playlist|Hold the music a moment|Clear the music queue
music_now_playing|Tell me what we're listening to|Who's this singer on the stereo|Which track is playing in the lounge|Read the song title that's on now|Who is performing this song|What is coming up in the current queue|Which group is playing right now|Can you name the artist on the current track
music_search|Find songs by Miles Davis in my collection|Look for a track called Hello in my library|Do I own any early Stones albums|Search for Pearl Jam without starting it|Find a copy of Sweet Dreams in my music catalog|Don't play it just find Adele in my music library|Can you look up Rocket Man in Music Core
music_browse|Show all music genres|Browse my collection by album|List artists from Tater Tube|Open the tracks browser|Let me look through the album catalog|Display my music library by artist
tater_tube_play|Play the show Lost on Tater Tube|Let's watch a movie called Aliens|Stream the pilot episode of Friends|Start watching The Office|Play the next episode of House on the TV|Put on the film Heat|I want to watch Star Wars
overseerr_request|Request a movie called Frozen via Overseerr|Get the film Amadeus added please|Ask Overseerr for the show Foundation|Put in a request for Gladiator|Submit a TV series request for Fargo
overseerr_details|See if Interstellar is available in Overseerr|Check what Heat is rated|What's the plot of Lost according to Overseerr|Is Dune already requested|What is the status of The Expanse in Overseerr
overseerr_trending|What new films are coming soon|List trending series on Overseerr|Show popular films on Overseerr today|Any upcoming shows worth seeing|What are people watching on TV now
comfyui_image_plugin|Design a poster showing an alpine lake|Make me a photo of a silver fox|Create an illustration of an airship|Draw a dancing penguin|Could you generate an original picture of a bookshop|I need an image of a castle in a forest|Paint a portrait of a pirate cat
comfyui_image_edit|Erase my brother from the attached photo|Use the existing image and change the hair color|Take the clutter out of this picture|Edit the file so the background is red|Remove the car in my uploaded photograph
comfyui_image_video|Make a short movie from the attached photo|Animate this picture of the ocean|Add motion to my uploaded photo|Bring my picture to life as a video|Move the clouds in this still image to make a clip
comfyui_audio_ace|Produce a brand new melody|Make some original background music for me|Compose and sing a song about snow|Generate a catchy commercial tune|Create an original dance song|Record a new instrumental for my presentation
memory_add|Remember this about me I live near a lake|Save the fact that my mom is from Georgia|Keep it in mind I don't eat pork|Make a mental note I enjoy baseball|Commit to memory that my birthday is in July|I want you to remember our cat's name is Ace
memory_remove|Please delete the memory of my previous employer|Forget the thing about my age|Don't remember my favorite fruit anymore|Erase the saved detail about my sister|Take my nickname out of your memory|Remove my stored shirt size
memory_recall|What have you learned about my family|Tell me what facts you remember about me|Do you remember my previous job|What did I say I liked to eat|Recall my stored travel preferences|What have I said about my parents|Search your memory for my dog's breed
personal_calendar|Tell me about my appointments next month|What's on the work calendar for next Tuesday morning|Read today's meeting schedule|Run through tomorrow's calendar
personal_email_search|Pull up all the mail with budget in the title|Get me last week's messages from Dana|Can you search my email for an order confirmation|Look for an email about the apartment
personal_email_summarize|Summarise my inbox|Recap recent messages from the coach|Summarize the last week of email|Give me the gist of the latest mail from Chris|Summarise all my work emails|What are the main points in the email about payroll|Do a quick digest of messages I got this morning
personal_actions|Tell me what I need to do from my mail|Are there action items in the inbox|List pending obligations found in emails|What outstanding tasks have come in by email|Which to dos from my email are not done|What's on my list of follow ups from my messages
personal_deliveries|Show me package updates|Which shipments are on their way|Look up when my delivery will arrive|Did my orders get delivered|What am I expecting in the mail this week|Any packages running late
personal_spending|Who got the most of my money recently|Show me my spending by store|My top merchants by amount spent|What have I spent on purchases|What does my spending history look like|Where do I spend the most cash|How much do I spend at the supermarket
personal_favorite_places|Which shops do I visit most often|What are my favorite places to shop|Do I go to any particular restaurants a lot|Which retailers do I prefer
personal_subscriptions|How much do I pay for streaming every month|What are my monthly subscription costs|Which repeating payments are scheduled|List my recurring service bills|What's my next subscription renewal date|When do my subscriptions come due
list_archive|What's inside the archive data.zip|Display file names in source.tar|Show all entries in the zip file|Inspect the contents of family.zip without extracting|List files within the compressed archive
extract_archive|Extract backup.tar.gz to a temporary folder|Decompress my data archive|Unpack open.zip|Unzip my downloads into documents|Expand the photos archive in pictures
list_tools|Which Verbas are enabled here|What tools have I got installed|Show the active kernel tools|List available functions for this chat|Give me the enabled tool list
chat|Why do songs make us sad|Could you explain how lights work|I'd like tips for sorting my downloads|How can I improve the battery life on a phone|Why does my network drop packets|My speaker sounds great today|I like the colors in the photo|I watched a movie yesterday|I do not need an announcement|Don't change the light color|Please do not play a sound|Can you explain what a memory is|What is the point of a music queue|What does an intercom do|I got my new camera today|Who invented the telephone|I fixed the kitchen fan
plan|Only if the dog is outside shut the gate|Search the news then send it to the team|Tell me if the gate is open then display the camera|Get the score and read my new mail|Start a timer and add a reminder|Read my schedule before you change my alarm|Add five to the previous one|Use the color you mentioned|Not so fast I meant the other person|Tomorrow at the same time as before|The newer result|Add another half an hour to it
"""


def synthetic():
    families = [FAMILIES.get(label) for _, label in data()[0]]
    for turn in turns():
        target = families[turn.target] if turn.target is not None else turn.route
        if target:
            yield turn.text, target
    for row in EXTRA.strip().splitlines():
        target, *texts = row.split("|")
        for text in texts:
            yield text, target
