"""Verified downloads and inference recipes for Tater's curated image models."""

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Download:
    url: str
    size: int
    sha256: str

    @property
    def filename(self) -> str:
        return f"{self.sha256[:12]}-{Path(urlsplit(self.url).path).name}"


@dataclass(frozen=True)
class DiffusionModel:
    id: str
    name: str
    description: str
    license_url: str
    modes: tuple[str, ...]
    files: tuple[tuple[str, Download], ...]
    options: tuple[str, ...]

    @property
    def size(self) -> int:
        return sum(file.size for _, file in self.files)


# Pinned Hugging Face revisions and LFS checksums for the quantized recipes.
Z_IMAGE = Download(
    "https://huggingface.co/leejet/Z-Image-Turbo-GGUF/resolve/c61c0e422dc8b541b7548cf33a4ef8302b0f8085/z_image_turbo-Q4_K.gguf",
    3_864_250_304, "14b375ab4f226bc5378f68f37e899ef3c2242b8541e61e2bc1aff40976086fbd",
)
Z_ENCODER = Download(
    "https://huggingface.co/unsloth/Qwen3-4B-Instruct-2507-GGUF/resolve/a06e946bb6b655725eafa393f4a9745d460374c9/Qwen3-4B-Instruct-2507-Q4_K_M.gguf",
    2_497_281_120, "3605803b982cb64aead44f6c1b2ae36e3acdb41d8e46c8a94c6533bc4c67e597",
)
Z_VAE = Download(
    "https://huggingface.co/Comfy-Org/z_image_turbo/resolve/6fc90a3b1b653e935a0d175e260736de25b84df5/split_files/vae/ae.safetensors",
    335_304_388, "afc8e28272cd15db3919bacdb6918ce9c1ed22e96cb12c4d5ed0fba823529e38",
)
FLUX = Download(
    "https://huggingface.co/leejet/FLUX.2-klein-4B-GGUF/resolve/3b1f5a9dc3abb32238b053aeb3d823c30afdacbd/flux-2-klein-4b-Q4_0.gguf",
    2_460_378_560, "d1023499ef3f2f82ff7c50e6778495195c1b6cc34835741778868428111f9ff4",
)
FLUX_ENCODER = Download(
    "https://huggingface.co/Qwen/Qwen3-4B-GGUF/resolve/bc640142c66e1fdd12af0bd68f40445458f3869b/Qwen3-4B-Q4_K_M.gguf",
    2_497_280_256, "7485fe6f11af29433bc51cab58009521f205840f5b4ae3a32fa7f92e8534fdf5",
)
FLUX_VAE = Download(
    "https://huggingface.co/Comfy-Org/flux2-klein/resolve/5b3abca5c0dc1ecd4eaf3340868d09063fc1c965/split_files/vae/flux2-vae.safetensors",
    336_211_292, "868fe7b343cc8f3a19dbcfcafbc3d5f888802be3f89bd81b65b3621a066ce8f3",
)
QWEN_IMAGE = Download(
    "https://huggingface.co/unsloth/Qwen-Image-2512-GGUF/resolve/899597deea5b6e8593a021684b4571e06b59ebea/qwen-image-2512-Q4_K_M.gguf",
    13_299_575_328, "134aa66a4cb27b46e7528486a37d87736a03e48cea6ba88e5de2068543ec6bcc",
)
QWEN_EDIT = Download(
    "https://huggingface.co/unsloth/Qwen-Image-Edit-2511-GGUF/resolve/52838251db242ddd8e8d0118de36c71006d7c397/qwen-image-edit-2511-Q4_K_M.gguf",
    12_842_830_432, "07951f61941a81e236cbd4a9b6f250d49626b3ba518f260135bf2e01a87cf1c8",
)
QWEN_ENCODER = Download(
    "https://huggingface.co/unsloth/Qwen2.5-VL-7B-Instruct-GGUF/resolve/68bb8bc4b7df5289c143aaec0ab477a7d4051aab/Qwen2.5-VL-7B-Instruct-Q4_K_M.gguf",
    4_683_072_384, "d16776dcd9a28d42758c2958ed3a752aabf20a305252cd64ff2be72b4a78c503",
)
QWEN_VISION = Download(
    "https://huggingface.co/unsloth/Qwen2.5-VL-7B-Instruct-GGUF/resolve/68bb8bc4b7df5289c143aaec0ab477a7d4051aab/mmproj-F16.gguf",
    1_354_163_040, "987dd0733033fb5dd9b124d1ca926ae865572e432384eee7618b2eec3e735e17",
)
QWEN_VAE = Download(
    "https://huggingface.co/Comfy-Org/Qwen-Image_ComfyUI/resolve/1f12b17be14c89b026c51a91d67c32f84bb047bc/split_files/vae/qwen_image_vae.safetensors",
    253_806_246, "a70580f0213e67967ee9c95f05bb400e8fb08307e017a924bf3441223e023d1f",
)

MODELS = {
    model.id: model for model in (
        DiffusionModel(
            "z-image-turbo", "Z-Image-Turbo", "Fast everyday image generation.",
            "https://huggingface.co/Tongyi-MAI/Z-Image-Turbo", ("generate",),
            (("--diffusion-model", Z_IMAGE), ("--llm", Z_ENCODER), ("--vae", Z_VAE)),
            ("--steps", "8", "--cfg-scale", "1", "--sampling-method", "euler"),
        ),
        DiffusionModel(
            "flux-klein-4b", "FLUX.2 Klein 4B", "Create and edit images with one download.",
            "https://huggingface.co/black-forest-labs/FLUX.2-klein-4B", ("generate", "edit"),
            (("--diffusion-model", FLUX), ("--llm", FLUX_ENCODER), ("--vae", FLUX_VAE)),
            ("--steps", "4", "--cfg-scale", "1", "--sampling-method", "euler"),
        ),
        DiffusionModel(
            "qwen-image-2512", "Qwen-Image-2512", "For detailed images, posters, and lettering.",
            "https://huggingface.co/Qwen/Qwen-Image-2512", ("generate",),
            (("--diffusion-model", QWEN_IMAGE), ("--llm", QWEN_ENCODER), ("--vae", QWEN_VAE)),
            ("--steps", "30", "--cfg-scale", "4", "--sampling-method", "euler", "--flow-shift", "3"),
        ),
        DiffusionModel(
            "qwen-image-edit-2511", "Qwen-Image-Edit-2511", "For targeted changes to an existing image.",
            "https://huggingface.co/Qwen/Qwen-Image-Edit-2511", ("edit",),
            (("--diffusion-model", QWEN_EDIT), ("--llm", QWEN_ENCODER), ("--vae", QWEN_VAE),
             ("--llm_vision", QWEN_VISION)),
            ("--steps", "20", "--cfg-scale", "2.5", "--sampling-method", "euler", "--flow-shift", "3",
             "--model-args", "qwen_image_zero_cond_t=true"),
        ),
    )
}
DEFAULT_MODELS = {"generate": "z-image-turbo", "edit": "flux-klein-4b"}

_RELEASE = "https://github.com/leejet/stable-diffusion.cpp/releases/download/master-1247-bb5af6a"
RUNTIMES = {
    "metal": Download(
        f"{_RELEASE}/sd-master-bb5af6a-bin-Darwin-macOS-26.7.3-arm64.zip",
        48_617_939, "7e4271f0fad6053888d6e8714048944717870102e97c0dda3239456509505e56",
    ),
    "vulkan": Download(
        f"{_RELEASE}/sd-master-bb5af6a-bin-Linux-Ubuntu-24.04-x86_64-vulkan.zip",
        45_991_965, "9ef7ac5041f41d8d18a0b850105db188912d06b6b95c58d70c22b5e6e2d28750",
    ),
    "cpu": Download(
        f"{_RELEASE}/sd-master-bb5af6a-bin-Linux-Ubuntu-24.04-x86_64.zip",
        35_377_312, "4324c505189a32cffefe0317af798e6f03a172d2ae577b7bf573b9c1bde2d690",
    ),
}
