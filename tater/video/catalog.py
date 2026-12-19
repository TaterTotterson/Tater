"""Pinned short-clip recipes for the same sd-cli build used by Images."""

from dataclasses import dataclass

from tater.images.catalog import DiffusionModel, Download


@dataclass(frozen=True)
class VideoModel(DiffusionModel):
    width: int
    height: int
    fps: int
    steps: int
    audio: bool


# Q6_K conversion of FastVideo's three-step FullAttn checkpoint (3e187042).
FASTWAN = Download(
    "https://huggingface.co/PatiPix/FastWan2.2-TI2V-5B-GGUF/resolve/8dd948e84ba5342cf3bf1cc0fcb3ce654100a611/FastWan2.2-TI2V-5B-Q6_K.gguf",
    4_141_808_800, "219b7707993aab360e4b187e2a652a67831bab396f4c6e053a0dfaf40cce172f",
)
UMT5 = Download(
    "https://huggingface.co/city96/umt5-xxl-encoder-gguf/resolve/b535255bee98c2b0a59ea7c0ae2dcd0c6657b3b7/umt5-xxl-encoder-Q5_K_M.gguf",
    4_145_878_880, "eaea358bb438c5d211721a4feecc162000e3636e9cb96f51e216f1f44ebd12ce",
)
WAN_VAE = Download(
    "https://huggingface.co/Comfy-Org/Wan-2.2/resolve/5df3a4a3ed0628002308022198249dbbbd045d09/split_files/vae/wan2.2_vae.safetensors",
    1_409_400_960, "e40321bd36b9709991dae2530eb4ac303dd168276980d3e9bc4b6e2b75fed156",
)
GEMMA = Download(
    "https://huggingface.co/unsloth/gemma-3-12b-it-GGUF/resolve/d15e4c7dc21dc55d56bf8549db57a71ad8a2a35d/gemma-3-12b-it-UD-Q4_K_XL.gguf",
    7_432_229_216, "68d0b2d09575a5ad04c71c61598d1a74b63d26db89cc6e379314ade5f3beb0b3",
)
LTX = Download(
    "https://huggingface.co/unsloth/LTX-2.3-GGUF/resolve/96e8ed4925ead3db9ff4d0084f165ef6a74f28d0/distilled-1.1/ltx-2.3-22b-distilled-1.1-UD-Q4_K_M.gguf",
    16_388_660_768, "906beb54de87aa7e25a7d18e16df1b22361b0fa6546e0a88839f55ea82111592",
)
CONNECTORS = Download(
    "https://huggingface.co/unsloth/LTX-2.3-GGUF/resolve/96e8ed4925ead3db9ff4d0084f165ef6a74f28d0/text_encoders/ltx-2.3-22b-distilled_embeddings_connectors.safetensors",
    2_312_144_712, "c61cbb396e2a8175d8b2da51f0fdac885a4ccd22c9f64dafa5aa2c455dc8a507",
)
AUDIO_VAE = Download(
    "https://huggingface.co/unsloth/LTX-2.3-GGUF/resolve/96e8ed4925ead3db9ff4d0084f165ef6a74f28d0/vae/ltx-2.3-22b-distilled_audio_vae.safetensors",
    364_853_140, "3cd6a6eb8cb28f5ecc12f1f3126952b2a3d2b0b42ad3270e63cefafafe0d9b57",
)
VIDEO_VAE = Download(
    "https://huggingface.co/unsloth/LTX-2.3-GGUF/resolve/96e8ed4925ead3db9ff4d0084f165ef6a74f28d0/vae/ltx-2.3-22b-distilled_video_vae.safetensors",
    1_452_256_522, "e68d6d8f8a42942ac9b862cc315beb3bc30805a8876c7ad63ba5bf7a2b8e168a",
)

MODELS = {
    model.id: model for model in (
        VideoModel(
            "fastwan-2.2-5b", "FastWan 2.2 5B", "Silent clips from text or a photo. The smaller download.",
            "https://huggingface.co/FastVideo/FastWan2.2-TI2V-5B-FullAttn-Diffusers", ("generate",),
            (("--diffusion-model", FASTWAN), ("--t5xxl", UMT5), ("--vae", WAN_VAE)),
            ("--sampling-method", "lcm", "--sigmas", "1,0.757,0.522,0", "--vae-tiling",
             "--vae-tile-size", "256x256", "--flash-attn", "off,diffusion=on"),
            width=832, height=480, fps=16, steps=3, audio=False,
        ),
        VideoModel(
            "ltx-2.3-distilled", "LTX-2.3 Distilled 1.1", "Create video with synchronized sound from text or a photo.",
            "https://huggingface.co/Lightricks/LTX-2.3", ("generate",),
            (("--diffusion-model", LTX), ("--llm", GEMMA), ("--embeddings-connectors", CONNECTORS),
             ("--vae", VIDEO_VAE), ("--audio-vae", AUDIO_VAE)),
            ("--sampling-method", "euler", "--sigmas", "1,0.99375,0.9875,0.98125,0.975,0.909375,0.725,0.421875,0"),
            width=768, height=512, fps=24, steps=8, audio=True,
        ),
    )
}
