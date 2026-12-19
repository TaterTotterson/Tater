# Models and media

[Back to Tater](../README.md) · [Chat](#chat-models) · [Tater Dual](#decision-routing) · [Music](#music-generation) · [Images](#images) · [Video](#video-generation)

## Chat models

Open **Settings → Models & intelligence → Chat models & routing → Base**. The Base model handles everyday chat. You can start with one model and add more later.

| Where the model runs | What to select |
| --- | --- |
| On this computer | Download a GGUF file in **Model library**, then select **llama.cpp** and choose the downloaded model. |
| On an API server such as Ollama, LM Studio, LocalAI, Lemonade, or vLLM | Select **OpenAI-Compatible** and enter the host, port, model name, and API key if required. |
| On a separate llama.cpp server | Select **Remote llama.cpp** and enter the server details. |
| On a Spud Hub you’ve paired | Select **Paired Spud Hub**. |

To share requests across servers, select **Add round-robin route**. Terminal and Vision can use their own models. With **Beast Mode**, you can assign separate models to planning (Astraeus), verification (Thanatos), and writing the reply (Hermes).

### Local models

- **Downloads.** Tater stores GGUF files and matching `mmproj*.gguf` vision projectors in `agent_lab/models/llm/llama-cpp/` by default. For gated or private models and higher download limits, save your token in the Hugging Face integration.
- **Memory.** Adjust context length in **Chat models & routing**. Tater suppresses thinking output by default on supported local providers.
- **Hardware.** Tater uses the `llama-server` built during setup and offloads work to the GPU when supported. Set `TATER_LLAMA_CPP_N_GPU_LAYERS=0` for CPU only or `TATER_LLAMA_CPP_SERVER_BIN` to use a different server binary.

### Vision

To ask questions about a photo, open **Models & intelligence → Vision**. If your Base model supports images, Tater can reuse the loaded copy. You can also select a dedicated local vision model or an OpenAI-compatible service. To create or edit pictures, see [Images](#images).

## Decision routing

[Tater Dual v1](https://huggingface.co/TaterTotterson/Tater-Dual-v1) helps Tater decide how to handle a request. When its two classifiers agree, Tater can reply directly or use one tool. Hydra uses full planning for multi-step or uncertain requests and whenever Tater Dual is unavailable.

**Tater Dual is on by default and supports English.** If you usually use another language, open **Models & intelligence → Chat models & routing → Decision Router** and turn off **Use Tater Dual**. Tater will use full planning for every request.

The first download is about 108 MB and uses about 144 MB of disk space after installation. Tater verifies the files and reuses them until a revision or repair is needed. It works on a CPU. Turning the feature off skips loading and downloading at startup. Turning it back on reuses the verified files.

## Create media

Open **Settings → Models & intelligence → Audio & video**. Enable the feature you want and watch the download progress. Each selection activates a built-in tool. You can start using it once the model is ready.

- **Memory.** New installations load models on demand. Turn on **Keep loaded** to load a model at startup and keep it in memory between requests. If an image or video model can’t load at startup, Settings explains why and Tater tries again on demand.
- **Duplicate tools.** If you have a Verba for the same task, choose which one to use. Disable the Verba under **Verba → Installed** or turn off the matching model here.
- **Permissions.** Under **Privacy & access → Tool permissions**, you can limit individual media tools to administrators.

## Music generation

Enable [ACE Music V1 Flash](https://acemusic.ai) in **Music generation**. Ask for a song or instrumental, describe the sound, or include your own lyrics.

> Make a 20-second acoustic jingle about the first cup of coffee in the morning.

Tater sends an MP3 to supported chats or plays the song on the satellite you asked. Under **Generated songs**, you can listen, download, and delete tracks even when the model is off.

By default, the model unloads after 15 idle minutes. If you already had ACE Music enabled before this setting was added, **Keep loaded** stays on. See the [ACE Music model license](https://huggingface.co/ACE-Music/ACE-Music-V1-Flash/blob/main/LICENSE).

## Images

Open **Images**. Select a model under **Generate** to create pictures from text, or under **Edit** to change an attached or recent chat image. You can enable either tool or both.

| You want to | Model |
| --- | --- |
| Generate an image quickly | Z-Image-Turbo |
| Create and edit with one download | FLUX.2 Klein 4B |
| Create detailed images or posters with lettering | Qwen-Image-2512 |
| Make targeted changes to a picture | Qwen-Image-Edit-2511 |

When both tools use the same model, Tater loads one copy. Open **Gallery** to view, download, or delete images.

## Video generation

In **Video generation**, choose a model. The feature starts off and interrupted downloads can resume.

| Model | Clip | Download |
| --- | --- | --- |
| [FastWan 2.2 5B](https://huggingface.co/FastVideo/FastWan2.2-TI2V-5B-FullAttn-Diffusers) | Silent | 9.7 GB |
| [LTX-2.3 Distilled 1.1](https://huggingface.co/Lightricks/LTX-2.3) | With synchronized sound | 28 GB |

Describe a scene, or attach a photo and ask “Animate this photo so the waves roll onto the beach.” The default clip lasts three seconds. You can request two to five seconds.

Supported chats receive an MP4. Satellite requests run in the background. If the requesting screen supports video and its player is free, Tater plays the clip once. Every finished clip goes into **Gallery**. Administrators can track progress, cancel a render, play a video, download it, or delete it.

<details>
<summary>How FastWan uses memory on Apple Silicon</summary>

Tater pairs [FastWan Q6_K](https://huggingface.co/PatiPix/FastWan2.2-TI2V-5B-GGUF) with the [Q5_K_M text encoder](https://huggingface.co/city96/umt5-xxl-encoder-gguf). Before each job, Tater checks whether there’s enough memory to decode full frames with MLX. If memory is tight or MLX is unavailable, Tater uses the standard tiled decoder with the same model files.

</details>

## Calling media tools from a Verba

These examples run inside an async function. Creations made through the built-in engines appear in the same library or gallery as chat requests.

```python
from tater.audio.music_generation import generate_music

song = await generate_music(prompt, lyrics=lyrics, duration_seconds=20)
```

The call waits for the installed model to load. It raises `MusicGenerationUnavailable` when the model is disabled, downloading, or unavailable. Pass an optional `on_progress` callback to receive stage changes. The result includes the track ID, MP3 bytes, filename, title, duration, and attribution.

```python
from tater.video.generation import render_video

clip = await render_video(prompt, source=image_bytes, duration_seconds=3)
```

Omit `source` for text-only generation. The result includes `video_bytes` and the saved gallery `item`. Images and videos share a rendering engine that handles one job at a time.
