"""Linux acceleration for the shared image and video renderer."""

from __future__ import annotations

import logging
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

from tater.images.catalog import DiffusionModel

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Device:
    backend: str
    binary: Path
    identifier: str
    name: str


def cuda_binary() -> Path | None:
    configured = os.getenv("TATER_SD_CUDA_BIN")
    if configured:
        path = Path(configured).resolve()
        if path.is_file() and os.access(path, os.X_OK):
            return path
    return None


def probe(binary: Path, backend: str, env: dict[str, str]) -> Device | None:
    """Use the same driver, permissions and device visibility as the actual render."""
    try:
        output = subprocess.run(
            [str(binary), "--list-devices"], stdin=subprocess.DEVNULL, capture_output=True,
            env=env, cwd=binary.parent, timeout=20, check=True, text=True, errors="replace",
        )
    except (OSError, subprocess.SubprocessError) as exc:
        logger.warning("Could not probe %s rendering: %s", backend, exc)
        return None

    prefix = {"vulkan": "Vulkan", "cuda": "CUDA"}[backend]
    fallback = None
    for line in (output.stdout + "\n" + output.stderr).splitlines():
        # CPU descriptions can also contain "Radeon". Ignore driver diagnostics
        # and Vulkan software rasterizers even when a loader is present.
        match = re.fullmatch(rf"({prefix}\d+)\s+(.+)", line.strip(), re.IGNORECASE)
        if not match or re.search(r"llvmpipe|lavapipe|swiftshader|softpipe", match[2], re.IGNORECASE):
            continue
        device = Device(backend, binary, match[1], match[2])
        if backend == "cuda" or os.getenv("TATER_SETUP_PROFILE") != "rocm" or _is_amd(device):
            return device
        fallback = fallback or device
    return fallback


def _is_amd(device: Device) -> bool:
    return bool(re.search(r"AMD|Radeon|RADV", device.name, re.IGNORECASE))


def free_vram(device: Device) -> int:
    """Return bytes. Keep conservative settings if telemetry is absent or ambiguous."""
    try:
        if device.backend == "cuda":
            output = subprocess.run(
                ["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                capture_output=True, check=True, text=True, timeout=3,
            )
            return min(int(line) for line in output.stdout.splitlines()) * 1024**2
        if device.backend == "vulkan" and _is_amd(device):
            cards = Path("/sys/class/drm").glob("card[0-9]*/device")
            available = []
            for card in cards:
                if "-" in card.parent.name or (card / "vendor").read_text().strip() != "0x1002":
                    continue
                total = int((card / "mem_info_vram_total").read_text())
                used = int((card / "mem_info_vram_used").read_text())
                available.append(max(0, total - used))
            return min(available, default=0)
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    return 0


def render_options(model: DiffusionModel, device: Device | None) -> list[str]:
    options = list(model.options)
    if device is None:
        return ["--offload-to-cpu", *options]
    # Allow space for activations and the decoder in addition to the weights.
    # Check at job time since a language model may have loaded since setup.
    available = free_vram(device)
    keep_resident = available >= max(24 * 1024**3, model.size * 2 + 4 * 1024**3)
    if keep_resident and model.id == "fastwan-2.2-5b" and "--vae-tile-size" in options:
        options[options.index("--vae-tile-size") + 1] = "512x512"
    args = ["--backend", device.identifier]
    if not keep_resident:
        args.append("--offload-to-cpu")
    return args + options
