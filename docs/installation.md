# Install Tater

[Back to Tater](../README.md) · [First setup](../README.md#start-your-first-chat)

Choose one installation method for the computer that will run Tater.

- [Mac app](#macos-app-installation) for a guided installation
- [Unraid](#unraid-installation) or [Home Assistant](#home-assistant-installation) from the app or add-on store
- [Tater Embedded](#satellite1-raspberry-pi-tater-embedded) for a Raspberry Pi Zero 2 W with the Satellite1 HAT
- [Docker](#docker-installation) for a Linux server with a [CPU](#cpu-docker), [NVIDIA GPU](#nvidia-docker), or [AMD GPU](#amd-docker)
- [Local installation](#local-installation) to run directly on Linux or macOS from source

## macOS app installation

<p>
  <a href="https://taterassistant.com">
    <img alt="Download Tater for macOS" src="https://img.shields.io/badge/macOS-Download%20Tater-000000?style=for-the-badge&logo=apple&logoColor=white" />
  </a>
</p>

1. [Download the macOS installer](https://taterassistant.com), open the DMG, and drag **Tater.app** into **Applications**.
2. Open **Tater**. The first launch prepares the app and opens TaterOS.
3. [Finish setup](../README.md#start-your-first-chat) in the app.

Closing the window keeps Tater running. Use the menu bar to reopen it, open the browser view, stop or restart the server, check logs and updates, or quit.

<details>
<summary>Where the Mac app stores files and runs its services</summary>

The app keeps its Python runtime, virtual environment, settings, logs, updates, and `agent_lab` data in `~/.taterassistant/`, separate from a source checkout. If Python 3.11 is unavailable, the launcher downloads CPython 3.11 into `~/.taterassistant/python/`. The app includes the pinned AirPlay sender and receiver and repairs missing Python AirPlay dependencies at startup.

The server listens on `0.0.0.0:8501`. The native window opens `127.0.0.1:8501`.

</details>

## Unraid installation

<img width="100" height="44" alt="Unraid" src="https://github.com/user-attachments/assets/87351bed-3321-4a43-924f-fecf2e4e700f" />

Install **Tater** from **Unraid Community Apps**. Map `/app/agent_lab` and `/app/.runtime` to persistent storage, preferably on the cache drive. For local time, set `TZ` and map `/etc/localtime` and `/etc/timezone`.

Start the container and [finish setup](../README.md#start-your-first-chat).

## Home Assistant installation

Add the [Tater add-on repository](https://github.com/TaterTotterson/hassio-addons-tater) to Home Assistant.

[![Add Repository to Home Assistant](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https://github.com/TaterTotterson/hassio-addons-tater)

1. Install **Tater AI Assistant** from the Add-on Store.
2. Configure the language model in the add-on settings.
3. Start Tater and [finish setup](../README.md#start-your-first-chat).

If you only need satellites for HA Assist or Mini-Tater, see the [Home Assistant Bridge](../README.md#home-assistant-bridge).

## Satellite1 Raspberry Pi (Tater Embedded)

<p>
  <a href="https://github.com/TaterTotterson/Tater-SAT1-RPi/releases/latest">
    <img alt="Download Tater Embedded for SAT1 Raspberry Pi" src="https://img.shields.io/badge/Tater%20Embedded-Download%20Pi%20Image-F28C28?style=for-the-badge&logo=raspberrypi&logoColor=white" />
  </a>
</p>

Run Tater directly on a **Raspberry Pi Zero 2 W with the Satellite1 HAT** using
[Tater SAT1 RPi](https://github.com/TaterTotterson/Tater-SAT1-RPi). The
**Tater Embedded** image includes the Tater server, web interface, and voice
satellite on one device. Language models, speech recognition, and text-to-speech use remote providers.
Wake detection and audio run on the SAT1.

1. Download the **standalone (Tater Embedded)** `.img.xz` from the
   [latest SAT1 RPi release](https://github.com/TaterTotterson/Tater-SAT1-RPi/releases/latest).
2. In Raspberry Pi Imager, choose **Use Custom** and flash it to a **16 GB or larger microSD card**.
3. Insert the card, attach the Satellite1 HAT, and power it on. Allow several minutes for the first boot.
4. Join **Tater-SAT1-Setup-XXXXXX** and complete Wi-Fi setup. If the setup page does not open, browse to `http://192.168.4.1`. Wi-Fi configured in Imager connects automatically.
5. Open `http://<pi-ip>:8501` and [finish setup](../README.md#start-your-first-chat) to configure your remote model and speech providers.

See the [SAT1 image and setup guide](https://github.com/TaterTotterson/Tater-SAT1-RPi/blob/main/docs/IMAGE.md)
for hardware, flashing, and update details.

## Docker installation

Install Docker on the Linux host. Choose **one** of the commands below based on your hardware. Each example creates two storage folders in your current directory and starts Tater on port 8501.

- `tater-data/agent_lab` holds models, documents, logs, and Tater’s Redis data. Use fast local storage if possible.
- `tater-data/runtime` holds settings and satellite pairing credentials.

Keep both folders when updating the container. Run the command from their parent directory each time. Set `TZ` to your time zone and change `HTMLUI_PORT` if 8501 is in use. Tater uses host networking for the web app, voice, discovery, and media.

### Docker image comparison

| Linux host | Image tag | Chat | Supported speech engines | Images and video |
| --- | --- | --- | --- | --- |
| [CPU](#cpu-docker) | `:latest` | CPU | CPU | CPU on x86-64 |
| [NVIDIA](#nvidia-docker) | `:nvidia` | CUDA | CUDA | CUDA |
| [AMD](#amd-docker) | `:amd` | Vulkan | ROCm for PyTorch, Vulkan for llama.cpp | Vulkan |

Speech engines that don’t support your GPU use the CPU. If Settings shows **CPU** for an image or video model, rendering may take longer. To use the CPU for rendering only, add `-e TATER_MEDIA_BACKEND=cpu` before the image name.

### CPU Docker

Use this image on x86-64 or ARM64 Linux without GPU acceleration. Run the following commands from the directory where you want to keep your Tater data.

```bash
mkdir -p tater-data/agent_lab tater-data/runtime
docker pull ghcr.io/tatertotterson/tater:latest

docker run -d --name tater_webui \
  --restart unless-stopped \
  --network host \
  --cap-add NET_BIND_SERVICE \
  -e TZ=America/Chicago \
  -e HTMLUI_PORT=8501 \
  -v "$(pwd)/tater-data/agent_lab:/app/agent_lab" \
  -v "$(pwd)/tater-data/runtime:/app/.runtime" \
  ghcr.io/tatertotterson/tater:latest
```

[Open TaterOS](#open-tateros)

### NVIDIA Docker

On x86-64 Linux, install the NVIDIA driver and NVIDIA Container Toolkit first. Run the following commands from the directory where you want to keep your Tater data.

```bash
mkdir -p tater-data/agent_lab tater-data/runtime
docker pull ghcr.io/tatertotterson/tater:nvidia

docker run -d --name tater_webui \
  --restart unless-stopped \
  --gpus all \
  --network host \
  --cap-add NET_BIND_SERVICE \
  -e TZ=America/Chicago \
  -e HTMLUI_PORT=8501 \
  -v "$(pwd)/tater-data/agent_lab:/app/agent_lab" \
  -v "$(pwd)/tater-data/runtime:/app/.runtime" \
  ghcr.io/tatertotterson/tater:nvidia
```

[Open TaterOS](#open-tateros)

### AMD Docker

Use this image on supported Radeon and Ryzen AI systems running x86-64 Linux. It includes Vulkan and ROCm.

Install the AMD driver on the host. Check that `ls /dev/kfd /dev/dri/renderD*` lists both device types. Then run these commands from the directory where you want to keep your Tater data.

```bash
mkdir -p tater-data/agent_lab tater-data/runtime
docker pull ghcr.io/tatertotterson/tater:amd

docker run -d --name tater_webui \
  --restart unless-stopped \
  --device=/dev/kfd --device=/dev/dri \
  --network host \
  --cap-add NET_BIND_SERVICE \
  -e TZ=America/Chicago \
  -e HTMLUI_PORT=8501 \
  -v "$(pwd)/tater-data/agent_lab:/app/agent_lab" \
  -v "$(pwd)/tater-data/runtime:/app/.runtime" \
  ghcr.io/tatertotterson/tater:amd
```

[Open TaterOS](#open-tateros)

<details>
<summary>Build the AMD image from source with Docker Compose</summary>

From a [local checkout](#1-download-tater), run the Compose override.

```bash
docker compose -f docker-compose.yml -f docker-compose.amd.yml up -d --build
```

The default build includes all supported architectures. For a smaller image, set `TATER_ROCM_GFX_TARGET` to your GPU architecture before building. On Strix Halo, use `export TATER_ROCM_GFX_TARGET=gfx1151`.

</details>

### Open TaterOS

On the server, open [http://localhost:8501](http://localhost:8501). From another device on the same network, open `http://<server-ip>:8501`. If you changed the port, use the new port here too.

[Finish setup](../README.md#start-your-first-chat) to create your account and choose a chat model.

## Local installation

Choose this if you want to run Tater directly on a Linux computer or Mac.

### 1. Download Tater

```bash
git clone https://github.com/TaterTotterson/Tater.git
cd Tater
```

### 2. Run setup

```bash
sh setup_tater.sh
```

The setup menu asks which runtime fits your system, creates `.venv`, installs dependencies, and saves the selected profile. Tater supports Python 3.11 through 3.13. On supported Linux systems, setup can install a private Python runtime when the system version is unsuitable.

| Profile | Choose it for |
| --- | --- |
| CPU | Most Linux PCs and generic ARM systems |
| macOS | Apple Silicon Macs |
| NVIDIA | Linux PCs and servers with NVIDIA GPUs |
| AMD ROCm | Supported Linux systems with AMD GPUs or Ryzen AI |
| Jetson | NVIDIA Jetson systems |
| Thor | Jetson Thor systems |
| Edge | Pi-class or remote-only systems that connect to a Spud Hub |

To skip the menu, pass a profile name. The following command selects CPU mode.

```bash
sh setup_tater.sh cpu
```

Use `sh setup_tater.sh amd` (also accepted as `rocm`) for AMD or `sh setup_tater.sh nvidia` for NVIDIA. On AMD, setup prefers HIP for llama.cpp when the ROCm SDK is available and otherwise builds Vulkan. Images and video use Vulkan in either case. If setup adds your account to GPU access groups, restart the machine and rerun setup.

On NVIDIA, setup uses the CUDA toolkit to compile the image and video engine once per engine revision. Set `TATER_SETUP_SD_CUDA=0` to skip that build. The prebuilt Linux Vulkan and CPU renderers require x86-64 and glibc 2.38 or later.

Setup installs Tater's pinned Redis runtime for every profile, including Edge.
If macOS setup reports missing build tools, install `ffmpeg` and `cmake` with
Homebrew and rerun setup.

### 3. Start Tater

```bash
sh run_ui.sh
```

Tater listens on `0.0.0.0:8501` by default. Open [http://localhost:8501](http://localhost:8501) or use `http://<computer-ip>:8501` on another device. To change the port, start Tater with a different value for `HTMLUI_PORT`.

```bash
HTMLUI_PORT=8601 sh run_ui.sh
```

Once TaterOS opens, [finish setup](../README.md#start-your-first-chat).

<details>
<summary>Server logging and shutdown</summary>

`run_ui.sh` starts Uvicorn with `--no-access-log` to suppress individual request logs. On shutdown, Tater allows up to eight seconds for WebSocket and event-stream connections to close before cancelling them. Set `HTMLUI_GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS` to change this timeout.

</details>
