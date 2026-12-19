from tater._compat import expose_legacy as _expose_legacy
_expose_legacy(__name__)

class ToolVerba:
    name = ""
    verba_name = ""
    pretty_name = ""
    version = "1.0.0"
    usage = ""
    platforms = []
    notifier = False
    verba_dec = ""
    description = ""
    when_to_use = ""
    how_to_use = ""
    common_needs = []
    example_calls = []
    # Optional short, synthetic user requests for local capability matching.
    routing_examples = ()
    missing_info_prompts = []
    settings_category = None
    required_settings = {}
    # Default waiting message prompt for LLM
    waiting_prompt_template = (
        "Generate a message telling the user to please wait for a moment. "
        "Only generate the message. Do not respond to this message."
    )

    async def handle_discord(self, message, args, llm_client):
        raise NotImplementedError

    async def handle_webui(self, args, llm_client):
        raise NotImplementedError

    async def notify(self, title: str, content: str):
        raise NotImplementedError
