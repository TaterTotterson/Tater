"""Install one family of the pinned ROCm wheel's GPU kernels per Docker layer."""

from importlib import metadata
import os
import re
import subprocess
import sys


def selected_devices(extras, target: str, group: str) -> list[str]:
    supported = sorted(extra for extra in extras if re.fullmatch(r"device-gfx[0-9a-f]+", extra))
    if not supported or any(not extra.startswith(("device-gfx9", "device-gfx10", "device-gfx11", "device-gfx12")) for extra in supported):
        raise ValueError("Check the ROCm device families in the Dockerfile against the installed PyTorch wheel.")
    if target != "all":
        extra = "device-" + target.removeprefix("device-")
        if extra not in supported:
            raise ValueError(f"Unsupported TATER_ROCM_GFX_TARGET {target!r}. Use all or a supported GPU such as gfx1151.")
        supported = [extra]
    return [extra for extra in supported if extra.startswith("device-" + group)]


if __name__ == "__main__":
    wheel = metadata.metadata("torch")
    selected = selected_devices(wheel.get_all("Provides-Extra", []), os.environ["TATER_ROCM_GFX_TARGET"], sys.argv[1])
    if selected:
        subprocess.run([
            sys.executable, "-m", "pip", "install", "-c", "requirements-security.txt",
            "--index-url", "https://stable.repo.amd.com/rocm/whl-next/",
            f"torch[{','.join(selected)}]=={wheel['Version']}",
        ], check=True)
