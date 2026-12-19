"""Read public capability metadata without importing Shop code or reading user settings."""
import argparse
import ast
from collections import Counter
import json
from pathlib import Path
from types import SimpleNamespace


def attributes(body):
    values = {}
    for field in body:
        if isinstance(field, ast.Assign) and isinstance(field.targets[0], ast.Name):
            try:
                values[field.targets[0].id] = ast.literal_eval(field.value)
            except (TypeError, ValueError):
                pass
    return values


def plugins(path):
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.ClassDef):
            values = attributes(node.body)
            if isinstance(values.get("name"), str):
                yield SimpleNamespace(**values)


def inventory(shop):
    import hydra
    from tater.extensions.media_tools import TOOL_IDS
    from tater.extensions.runtime import META_TOOLS, _KERNEL_TOOL_PURPOSE_HINTS, _KERNEL_TOOL_USAGE_HINTS
    from spudex.hydra_tools import SPUDEX_TOOL_ROWS

    source = Path(__file__).resolve().parents[2]
    rows = {}

    def add(kind, key, description, usage, owner="", platforms=()):
        if not key or key in rows or not description:
            raise ValueError(f"Invalid or repeated tool {key} in {kind}/{owner}")
        rows[key] = dict(id=key, description=description.strip(), usage=usage.strip(),
                         kind=kind, owner=owner, platforms=platforms)

    for item in json.loads((shop / "manifest.json").read_text())["verbas"]:
        key = item["id"]
        plugin, = [p for p in plugins(shop / "verba" / f"{key}.py") if p.name == key]
        add("verba", key, hydra._tool_purpose(plugin), getattr(plugin, "usage", ""),
            platforms=getattr(plugin, "platforms", item["portals"]))
    for core in json.loads((shop / "core_manifest.json").read_text())["cores"]:
        path = shop / "cores" / (core["module_key"] + ".py")
        for node in ast.parse(path.read_text()).body:
            if isinstance(node, ast.FunctionDef) and node.name == "get_hydra_kernel_tools":
                tools = ast.literal_eval(node.body[-1].value)
                if not tools:
                    raise ValueError(f"Missing tool metadata for {path}")
                for item in tools:
                    add("core", item["id"], item["description"], item["usage"], core["id"],
                        item.get("platforms", ()))
    for key in sorted(META_TOOLS):
        add("kernel", key, hydra._KERNEL_TOOL_PURPOSE_HINTS.get(key) or _KERNEL_TOOL_PURPOSE_HINTS[key],
            hydra._KERNEL_TOOL_USAGE_HINTS.get(key) or _KERNEL_TOOL_USAGE_HINTS[key])
    for item in SPUDEX_TOOL_ROWS:
        add("kernel", item["id"], item["description"], item["usage"], "terminal")
    for file in ("audio/music_tool.py", "images/verba.py", "video/verba.py"):
        for plugin in plugins(source / "tater" / file):
            if plugin.name in TOOL_IDS:
                add("kernel", plugin.name, plugin.when_to_use, plugin.usage, "media")
    if TOOL_IDS - rows.keys():
        raise ValueError("Missing media tools")
    return list(rows.values())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shop", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = inventory(args.shop)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(Counter(t["kind"] for t in result), Counter(t["owner"] for t in result if t["owner"]))
    print("Without usage", [t["id"] for t in result if not t["usage"]])
