"""Prepare a local model candidate, without modifying v1 pins or the installed app."""
import argparse
import hashlib
import json
from pathlib import Path
import zipfile

from tater.llm.decision.checksums import FILES
from tater.llm.decision.router import TaterRouter


def digest(data):
    return hashlib.sha256(data).hexdigest()


def package(model, notices, output, *, release_v1=False):
    router = TaterRouter(model)
    if not all(m.gate_vocab for m in (router.primary, router.reviewer)):
        raise ValueError("Both encoders need trained standalone heads")
    if bool(router.primary.matcher) != bool(router.reviewer.matcher):
        raise ValueError("Both encoders must support the same routing features")
    if bool(router.primary.ranker) != bool(router.reviewer.ranker):
        raise ValueError("Only one encoder supports learned ranking")
    version = "v4" if router.primary.ranker else ("v3" if router.primary.matcher else "v2")
    if release_v1:
        if not router.primary.ranker or not router.primary.matcher:
            raise ValueError("The public v1 package requires both learned rankers and matchers")
        if any(m.conversation is None for m in (router.primary, router.reviewer)):
            raise ValueError("The public v1 package requires both sets of conversation classifiers")
        version = "v1"
    model_id = "tater-dual-" + version
    output.mkdir(parents=True, exist_ok=False)
    archive = output / f"{model_id}.zip"
    config = dict(archive=archive.name, model_id=model_id, format=model_id, assets={}, notices={})
    if release_v1:
        config["language"] = "en"
        (output / "README.md").write_bytes(Path(__file__).with_name("HUB_CARD.md").read_bytes())
    with zipfile.ZipFile(archive, "x", compression=zipfile.ZIP_DEFLATED) as z:
        for name, pinned in FILES.items():
            if name == "continuations.npz" and not release_v1 and not (model / name).is_file():
                continue
            data = (model / name).read_bytes()
            size, checksum = len(data), digest(data)
            trainable = {"intents.npz", "multi.npz", "details.npz", "continuations.npz"}
            if name.split("/")[-1] not in trainable and (size, checksum) != pinned:
                raise ValueError(f"Unexpected change to base asset {name}")
            config["assets"][name] = dict(size=size, sha256=checksum)
            z.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)
        for name in ("LICENSE-BGE.txt", "LICENSE-MiniLM.txt", "NOTICE.txt"):
            data = (notices / name).read_bytes()
            if name == "NOTICE.txt":
                data = data.replace(b"Tater Dual v1", f"Tater Dual {version}".encode(), 1)
            config["notices"][name] = digest(data)
            (output / name).write_bytes(data)
            z.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)
    config.update(bytes=archive.stat().st_size, sha256=digest(archive.read_bytes()))
    with zipfile.ZipFile(archive) as z:
        for name, info in config["assets"].items():
            if digest(z.read(name)) != info["sha256"]:
                raise ValueError(f"Archive verification failed on {name}")
        if z.testzip():
            raise ValueError("Archive CRC failed")
    (output / "config.json").write_text(json.dumps(config, sort_keys=True, indent=2) + "\n")
    return config


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument("notices", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--release-v1", action="store_true", help="Use the public v1 ID for the tested candidate")
    args = parser.parse_args()
    result = package(args.model, args.notices, args.output, release_v1=args.release_v1)
    print(result["archive"], result["bytes"], result["sha256"])
