"""Stage only the verified inference files for a local Tater Dual install."""
import argparse
import json
from pathlib import Path
import shutil
import tempfile

from tater.llm.decision.bundle import MODEL_ID, verify
from tater.llm.decision.checksums import FILES
from tater.llm.decision.encoder import BACKBONES
from .massive import REVISION


def export(source, destination):
    verify(source)
    target = destination / MODEL_ID
    if target.exists():
        raise FileExistsError(f"Destination already exists: {target}")
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination) as temp:
        staged = Path(temp) / MODEL_ID
        for name in FILES:
            path = staged / name
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / name, path)
        metadata = dict(id=MODEL_ID, assets=FILES, encoders={
            key: f"https://huggingface.co/{repo}/tree/{revision}"
            for key, (repo, revision, *_) in BACKBONES.items() if key in ("bge", "minilm")
        }, training=[
            "English examples filtered, deduplicated and relabeled from Amazon MASSIVE, FitzGerald et al., 2022.",
            "https://huggingface.co/datasets/AmazonScience/massive",
            "https://creativecommons.org/licenses/by/4.0/",
            f"https://huggingface.co/datasets/mteb/amazon_massive_intent/tree/{REVISION}",
            "Synthetic English utterances and Tater tool metadata.",
        ])
        (staged / "provenance.json").write_text(json.dumps(metadata, indent=2) + "\n")
        shutil.copyfile(Path(__file__).with_name("HUB_CARD.md"), staged / "MODEL_CARD.md")
        verify(staged)
        staged.rename(target)
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    print(export(args.source, args.destination))
