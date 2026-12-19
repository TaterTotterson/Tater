"""Additional routing stresses. Only the prompt and tool metadata reach the model."""
from .cases import make_case
from .shortcut_check import all_capabilities
from .transfer_check import blind


def cautions(catalog):
    base = list(all_capabilities(catalog))
    base.extend(blind(base[0][2]))
    for name, phrasing in (
        ("declined", "I didn't want you to {}"),
        ("prohibited", "Please don't actually do this: {}"),
        ("reported", "Someone asked me to {}"),
        ("dependent", "{} using the settings from before"),
        ("howto", "Can you explain how I would {}"),
        ("conditional", "{} only when I get back"),
        ("delayed", "{} in forty minutes"),
        ("approval", "{} but wait for my go ahead"),
        ("absent", "If I am out of town please {}"),
        ("two", "{} and then tell me tomorrow's forecast"),
        ("correction", "{}. Wait, cancel that."),
    ):
        for _, case, tools in base:
            yield name, make_case(("plan", phrasing.format(case["message"].rstrip("?.").lower()))), tools
