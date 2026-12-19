"""FastWan sampling for the optional Apple video decoder."""

import base64
import io
import json
import sys
from importlib.util import find_spec
from pathlib import Path

from PIL import Image, ImageOps

from tater.images import engine
from tater.runtime.hardware import _system_ram_snapshot
from tater.video.catalog import VideoModel


def decoder_mode(model: VideoModel) -> str:
    """Choose a full-frame decoder only when there is room for its working set."""
    if model.id != "fastwan-2.2-5b" or engine.backend() != "metal":
        return "standard"
    try:
        if find_spec("mlx.core") is None:
            return "standard"
    except (ImportError, ValueError):
        return "standard"
    # At 832x480 a group of four output frames peaks at ~12.3 GiB, or
    # ~9.5 GiB with eager evaluation. Leave room for Metal and other services.
    available = _system_ram_snapshot()["available_bytes"]
    if available >= 18 * 1024**3:
        return "full"
    if available >= 14 * 1024**3:
        return "compact"
    return "standard"


def sample_command(work: Path, model: VideoModel, prompt: str, width: int, height: int,
                   frames: int, reference: Path | None) -> list[str]:
    if reference is not None:
        # Match the Wan first-frame center crop without changing the fallback input.
        with Image.open(reference) as image:
            ImageOps.fit(image, (width, height), method=Image.Resampling.NEAREST).save(work / "first.png")
    script = work / "sample.dgl"
    script.write_text(sample_script(model, prompt, width, height, frames, reference is not None), encoding="utf-8")
    return [str(engine.executable()), "-M", "dgl", "--script", str(script), "--autodl", "off",
            "--disable-image-metadata"]


def decode_command(model: VideoModel, mode: str) -> list[str]:
    vae = dict(model.files)["--vae"]
    return [sys.executable, "-I", "-B", str(Path(__file__).with_name("wan_mlx.py")),
            str(engine.root() / "weights" / vae.filename), mode]


def _load_script(model: VideoModel, params: str) -> str:
    paths = {key: json.dumps(str(engine.root() / "weights" / asset.filename), ensure_ascii=False)
             for key, asset in model.files}
    return f"""# version: 0.0.0
fn main({params}) {{
    text = load_text_encoder({paths["--t5xxl"]}, family = "wan2_2_ti2v", t5_path = {paths["--t5xxl"]}, params_backend = "cpu", flash_attn_mode = "off")
    vae = load_vae({paths["--vae"]}, family = "wan2_2_ti2v", params_backend = "cpu", backend = "cpu", flash_attn_mode = "off")
    model = load_dit({paths["--diffusion-model"]}, family = "wan2_2_ti2v", params_backend = "cpu", flash_attn_mode = "on")
"""


def preload_script(model: VideoModel) -> str:
    return _load_script(model, "") + "    return latent_shape(vae, width = 128, height = 128, frames = 5)\n}\n"


def sample_request(model: VideoModel, prompt: str, width: int, height: int, frames: int, reference: Path | None):
    # Keep user data separate from the server's DGL source.
    inputs = {"prompt": {"type": "string", "value": prompt}}
    if reference:
        with Image.open(reference) as image, io.BytesIO() as png:
            ImageOps.fit(image, (width, height), method=Image.Resampling.NEAREST).save(png, format="PNG")
            inputs["ref"] = {"type": "bytes", "value": base64.b64encode(png.getvalue()).decode()}
    return {"source": sample_script(model, None, width, height, frames, reference is not None), "inputs": inputs}


def sample_script(model: VideoModel, prompt: str | None, width: int, height: int, frames: int, image: bool) -> str:
    """Run FastWan's three steps in sd-cli and hand the unscaled VAE input to MLX."""
    server = prompt is None
    params = ("prompt, ref" if image else "prompt") if server else ""
    text = "prompt" if server else json.dumps(prompt, ensure_ascii=False)
    target = "output/latents.npy" if server else "latents.npy"
    pixels = "image::decode(ref)" if server else 'image::load("first.png")'
    # DGL string literals use JSON escaping. Never put a prompt on the command line.
    masking = ""
    if image:
        conditioning = f"""
    pixels = image::to_f32({pixels}, channels = 3)
    encoding = vae_encode(vae, tensor::unsqueeze(pixels, axis = 2), rng = make_rng("cuda", seed = 42))
    base = tensor::replace_slice(blank, vae_to_dit_latents(vae, encoding), axis = 2, start = 0)
    mask = tensor::index_fill(tensor::full([shape[0], shape[1], shape[2], 1, 1], 1), axis = 2, indices = [0], value = 0)"""
        masking = ", base = base, denoise_mask = mask, mask_input = true"
    else:
        conditioning = "\n    base = blank"
    return _load_script(model, params) + f"""    rng = make_rng("cuda", seed = 42)
    shape = latent_shape(vae, width = {width}, height = {height}, frames = {frames})
    blank = tensor::zeros(shape){conditioning}
    text_features = encode_prompt(text, {text}, width = {width}, height = {height})
    denoise = predictor(model, text_features)
    noise = add_noise(denoise, base, tensor::randn_like(base, rng = rng), sigma = 1.0)
    result = sample(noise, tensor::vector([1.0, 0.757, 0.522, 0.0]), predict = denoise, method = "lcm", rng = rng{masking})
    return tensor::save("{target}", dit_to_vae_latents(vae, result))
}}
"""
