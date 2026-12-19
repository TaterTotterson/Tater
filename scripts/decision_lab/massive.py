"""English utterances from Amazon MASSIVE (CC BY 4.0), packaged by MTEB.

Only mapped intent families that have an equivalent in the lab are used.
A dataset intent does not guarantee the turn has every argument Hydra needs.
"""
import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path

REVISION = "940fd47a81eaa7f2cc7b129674d945d618ac38c2"
HASHES = {
    "train": "65e77f0f2596931671074e3d031a481bc798e5800daa2c886ce7aa26cc16cf22",
    "validation": "90707b81c3d1b70d6992b41d641a79f66874fdbf6c8a1cc4ccd97c246738fa67",
    "test": "6dd692a9c188f395956b0534b70486c8ed959fd6d7e50d26d419ff169d213894",
}

# This table maps public dataset labels to training classes only. It is never read by inference.
LABELS = {
    "play_music": "music_play",
    "calendar_query": "personal_calendar",
    "email_query": "personal_email_search",
    "weather_query": "weather_forecast",
    "news_query": "websearch",
    "general_joke": "joke_api",
    **{f"iot_{s}": "device_control" for s in (
        "wemo_on", "wemo_off", "coffee", "cleaning", "hue_lightoff", "hue_lighton",
        "hue_lightchange", "hue_lightdim", "hue_lightup",
    )},
    **{f"audio_volume_{s}": "satellite_volume" for s in ("up", "down", "mute", "other")},
    **{s: "chat" for s in ("qa_maths", "qa_definition", "general_greet", "cooking_recipe")},
}


def examples(folder, split):
    content = (folder / split / "en.json.gz").read_bytes()
    if sha256(content).hexdigest() != HASHES[split]:
        raise ValueError(f"Unexpected MASSIVE {split} file")
    for row in gzip.decompress(content).splitlines():
        item = json.loads(row)
        label = item["label"]
        if label in LABELS:
            yield item["text"], LABELS[label], label


if __name__ == "__main__":
    from huggingface_hub import snapshot_download
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    snapshot_download("mteb/amazon_massive_intent", repo_type="dataset", revision=REVISION,
                      local_dir=args.folder, allow_patterns=[s + "/en.json.gz" for s in HASHES])
    for split in HASHES:
        print(split, sum(1 for _ in examples(args.folder, split)))
