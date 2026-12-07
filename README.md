<div align="center">
  <a href="https://taterassistant.com">
    <img src="images/tater-logo-primary.png" alt="Tater AI Assistant" width="440"/>
  </a>
</div>
<p align="center">
  <a href="https://taterassistant.com">
    <img alt="Visit Tater Assistant" src="https://img.shields.io/badge/Tater%20Assistant-Visit%20Website-F28C28?style=for-the-badge&logo=googlechrome&logoColor=white" />
  </a>
  <a href="https://taterwakewords.com/">
    <img alt="Tater Wake Words: browse or request a wake word" src="https://img.shields.io/badge/Tater%20Wake%20Words-Browse%20and%20Request-F28C28?style=for-the-badge&amp;logo=googlechrome&amp;logoColor=white" />
  </a>
</p>

**Tater** is a local-first AI platform that can run local models through **llama.cpp**, or connect to remote OpenAI-compatible and llama.cpp APIs. It supports voice satellites like **VoicePE**, **Sat1**, **S3Box**, **ReSpeaker XVF3800**, supported **Amazon Echo** devices, and **ThirdReality S420**, plus portals for **Discord**, **Home Assistant**, **HomeKit**, **IRC**, **macOS**, **Matrix**, **Meshtastic**, **Telegram**, and **XBMC4Xbox**.

---

Continuous Bluetooth scanning is **off by default**. In Tater's global satellite
settings or the Home Assistant bridge's Voice Defaults, enable **Continuous
Bluetooth scanning** to receive ongoing BLE sensor broadcasts. Each capable
satellite can choose **Use global setting**, **On**, or **Off**. Scanning pauses
during voice activity. Turning it off preserves active GATT connections and
manual discovery. This does not restore Tater room presence or movement tracking;
HA integrations can consume the forwarded advertisements independently.

## Little Spud Companion App

Little Spud connects to your Tater Spud Hub for chat, TTS, STT, and notifications from your iOS or Android device.

<p>
  <a href="https://apps.apple.com/app/little-spud/id6781400718">
    <img alt="Download Little Spud on the App Store" src="https://img.shields.io/badge/App%20Store-Download%20Little%20Spud-0D96F6?style=for-the-badge&logo=apple&logoColor=white" />
  </a>
</p>

<p>
  <a href="https://play.google.com/store/apps/details?id=com.tatertotterson.littlespud.android">
    <img alt="Download Little Spud on Google Play" src="https://img.shields.io/badge/Google%20Play-Download%20Little%20Spud-34A853?style=for-the-badge&logo=googleplay&logoColor=white" />
  </a>
</p>

---

## Tater Voice Satellites

Bring Tater into every room with a dedicated voice satellite. Choose the
firmware for your hardware, then pair and manage it in **Voice & devices →
Satellites**.

See [satellite pairing and API access](docs/native_satellite_access.md) for setup
limits and management authentication.

| Your hardware | Firmware or runtime |
| --- | --- |
| Voice PE, Satellite1, ReSpeaker XVF3800 or ESP32-S3-BOX-3 | [Tater Native Firmware](https://github.com/TaterTotterson/Tater-Native-Firmware) |
| Original M5Stack Atom Echo (experimental) | [Tater Native Firmware](https://github.com/TaterTotterson/Tater-Native-Firmware) |
| Satellite1 HAT + Raspberry Pi | [Tater SAT1 RPi](https://github.com/TaterTotterson/Tater-SAT1-RPi) — ready-to-flash satellite-only or Tater Embedded images |
| Supported, unlocked Amazon Echo, Dot, Show or Spot | [Tater Echo Firmware](https://github.com/TaterTotterson/Tater-Echo-Firmware) |
| Linux computer or Raspberry Pi with a microphone and speaker | [Tater Linux Satellite](https://github.com/TaterTotterson/Tater-Linux-Satellite) |
| ThirdReality Voice & Music Assistant (S420) | [Tater ThirdReality Voice Firmware](https://github.com/TaterTotterson/Tater-ThirdReality-Voice-Firmware) |

For the original Atom Echo, open its satellite settings to select **Wake word**,
**Push-to-talk**, or **Wake word and push-to-talk**. Button activation means hold
to speak, then release to send. These are per-device settings and apply live.
Wake bundles automatically use their matching boundary model when one is
included. Bundles without a boundary model use wake detection alone; there is
no separate boundary switch.

### Ethernet and PoE adapters

Both Tater Echo Firmware and Tater Native Firmware support USB Ethernet on
compatible hardware. The tested powered adapter is the
[UCTRONICS B0B9ZLVGJ4 (U6113)](https://www.amazon.com/dp/B0B9ZLVGJ4).
It carries Ethernet data over USB and can supply 5 V device power from a
compatible PoE switch/injector. A power-only PoE splitter does not provide
USB Ethernet data. For the native USB-C boards, add a **data-capable
Micro-USB female → USB-C male converter**.

| Satellite | Connection and support |
| --- | --- |
| SAT1, Voice PE, ReSpeaker XVF3800, and ESP32-S3-BOX-3 | Use Native Firmware **0.7.0+** and a **data-capable Micro-USB female → USB-C male converter**. Connect to the ESP32 USB port (the XIAO port on ReSpeaker, not a separate XMOS USB audio port), then cold boot through the powered adapter. |
| Supported Echo satellites | The same adapter was tested on Biscuit, Checkers, Cronos, Crown, Athena, and Rook. Biscuit can receive power through it; the other listed models retain their normal power supplies. Follow the [Echo adapter and per-device instructions](https://github.com/TaterTotterson/Tater-Echo-Firmware#usb-ethernet-adapters). |

## Home Assistant Bridge

The [Home Assistant bridge](https://github.com/TaterTotterson/Tater-Home-Assistant-Satellites)
supports HA Assist and optional **Mini-Tater** without needing the main Tater app.
Choose the main Tater app for the full feature set and deeper customization.

---

# Installation

Choose the installation that matches your system:

- **macOS app**, **Unraid**, and **Home Assistant** provide guided installation options.
- **SAT1 Raspberry Pi image** runs Tater and its voice satellite together on Satellite1 hardware.
- **Docker** is the easiest choice for most other Linux servers.
- **Local installation** is best when you want direct access to the hardware and Python environment.

> **Model note:** Tater is designed around local models and local OpenAI-compatible servers such as Ollama, LM Studio, LocalAI, and Lemonade.

## macOS App Installation

<p>
  <a href="https://taterassistant.com">
    <img alt="Download Tater for macOS" src="https://img.shields.io/badge/macOS-Download%20Tater-000000?style=for-the-badge&logo=apple&logoColor=white" />
  </a>
</p>

1. **Download the latest macOS installer**

   [Download the latest Tater for macOS](https://taterassistant.com)

2. **Install Tater**

   Open the DMG, then drag **Tater.app** into **Applications**.

3. **Launch Tater**

   Open **Tater** from Applications. On first launch, the app prepares its private runtime under:

   ```text
   ~/.taterassistant/
   ```

   The app stores its managed Python runtime, virtual environment, runtime settings, logs, updates, and `agent_lab` data there. It does not use this source checkout's `.venv`, `.runtime`, or `agent_lab` folders. The app also includes the pinned AirPlay sender and receiver, and its startup environment check repairs any missing Python-side AirPlay support automatically.

4. **Finish setup in TaterOS**

   The app listens on `0.0.0.0:8501` and opens `127.0.0.1:8501` in the native window. If Python 3.11 is not already available, the launcher downloads a standalone CPython 3.11 runtime into `~/.taterassistant/python/` and uses it to build the private venv.

Closing the window keeps Tater running in the menu bar. Use the menu bar item to reopen Tater, open it in a browser, stop, restart, show logs, check for updates, install available updates, or quit.

Once the WebUI is up, continue to **Post-Install Setup** below.

## Unraid Installation

<img width="100" height="44" alt="unraid_logo_black-339076895" src="https://github.com/user-attachments/assets/87351bed-3321-4a43-924f-fecf2e4e700f" />

Tater is available in the **Unraid Community Apps** store.

You can install **Tater** directly from the Unraid App Store with a one-click template.

Unraid note:

- Add container path mappings for `/app/agent_lab` and `/app/.runtime` to persistent, preferably cache-backed storage.
- Also set `TZ` and map `/etc/localtime` plus `/etc/timezone` if you want local time inside the container.

Once the Unraid containers are installed and running, continue to **Post-Install Setup** below.

## Home Assistant Installation

A dedicated Home Assistant add-on repository is available here:

https://github.com/TaterTotterson/hassio-addons-tater

Click the button below to add the repository to Home Assistant:

[![Add Repository to Home Assistant](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](
https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https://github.com/TaterTotterson/hassio-addons-tater
)

Once added, the **Tater AI Assistant** add-on will appear in the Home Assistant Add-on Store.

Install order:

1. Install Tater AI Assistant.
2. Configure your LLM settings in the Tater add-on.
3. Start Tater.

Once the add-ons are running, continue to **Post-Install Setup** below.

## Satellite1 Raspberry Pi (Tater Embedded)

<p>
  <a href="https://github.com/TaterTotterson/Tater-SAT1-RPi/releases/latest">
    <img alt="Download Tater Embedded for SAT1 Raspberry Pi" src="https://img.shields.io/badge/Tater%20Embedded-Download%20Pi%20Image-F28C28?style=for-the-badge&logo=raspberrypi&logoColor=white" />
  </a>
</p>

Run Tater directly on a **Raspberry Pi Zero 2 W with the Satellite1 HAT** using
[Tater SAT1 RPi](https://github.com/TaterTotterson/Tater-SAT1-RPi). The
**Tater Embedded** image includes the Tater server, web interface, and voice
satellite on one device. Language models, STT, and TTS use remote providers;
wake detection and audio run on the SAT1.

1. Download the **standalone (Tater Embedded)** `.img.xz` from the
   [latest SAT1 RPi release](https://github.com/TaterTotterson/Tater-SAT1-RPi/releases/latest).
2. In Raspberry Pi Imager, choose **Use Custom** and flash it to a **16 GB or larger microSD card**.
3. Insert the card, attach the Satellite1 HAT, and power it on. Allow several minutes for the first boot.
4. Join **Tater-SAT1-Setup-XXXXXX** and complete Wi-Fi setup. If the setup page does not open, browse to `http://192.168.4.1`. Wi-Fi configured in Imager connects automatically.
5. Open `http://<pi-ip>:8501` and continue to **Post-Install Setup** below to configure your remote model and speech providers.

See the [SAT1 image and setup guide](https://github.com/TaterTotterson/Tater-SAT1-RPi/blob/main/docs/IMAGE.md)
for hardware, flashing, and update details.

## Docker Installation

Use this method on a Linux server with Docker installed.

### 1. Create persistent storage

Run these commands from the directory where you want to keep Tater's data:

```bash
mkdir -p tater-data/agent_lab tater-data/runtime
```

- `agent_lab` stores models, documents, logs, and Tater's internal Redis data.
- `runtime` stores settings and native satellite pairing credentials.

Keep both directories when you update or recreate the container. Fast local storage is recommended; avoid network-mounted or unusually slow storage for `agent_lab`.

### 2. Start Tater

```bash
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

Change `TZ` if needed. Tater uses host networking for WebUI, voice, discovery, and media services.

### 3. Open TaterOS

Open one of these addresses:

- [http://localhost:8501](http://localhost:8501) on the server
- `http://<server-ip>:8501` from another device on the same network

If port 8501 is already in use, change `HTMLUI_PORT` in the command. Continue to **Post-Install Setup** after TaterOS opens.

### NVIDIA Docker

The NVIDIA image is available for amd64 systems with an NVIDIA driver and NVIDIA Container Toolkit installed:

```bash
docker pull ghcr.io/tatertotterson/tater:nvidia
```

Use the Docker command above, add `--gpus all`, and replace the final image name with `ghcr.io/tatertotterson/tater:nvidia`.

## Local Installation

Use this method on Linux or macOS when you want Tater to run directly on the host.

### 1. Download Tater

```bash
git clone https://github.com/TaterTotterson/Tater.git
cd Tater
```

### 2. Run setup

```bash
sh setup_tater.sh
```

The setup menu asks which runtime fits your system, creates `.venv`, installs dependencies, and saves the selected profile. Tater supports Python 3.11 through 3.13; on supported Linux systems, setup can install a private Python runtime when the system version is unsuitable.

| Profile | Choose it for |
| --- | --- |
| CPU | Most Linux PCs and generic ARM systems |
| macOS | Apple Silicon Macs |
| NVIDIA | Linux PCs and servers with NVIDIA GPUs |
| AMD ROCm | Supported Linux systems with AMD GPUs or Ryzen AI |
| Jetson | NVIDIA Jetson systems |
| Thor | Jetson Thor systems |
| Edge | Pi-class or remote-only systems that connect to a Spud Hub |

To skip the menu, pass the profile name directly—for example:

```bash
sh setup_tater.sh cpu
```

Setup installs Tater's pinned Redis runtime for every profile, including Edge.
If macOS setup reports missing build tools, install `ffmpeg` and `cmake` with
Homebrew and rerun setup.

### 3. Start Tater

```bash
sh run_ui.sh
```

Tater listens on `0.0.0.0:8501` by default. Open [http://localhost:8501](http://localhost:8501), or use `http://<computer-ip>:8501` from another device. To use a different port:

```bash
HTMLUI_PORT=8601 sh run_ui.sh
```

Continue to **Post-Install Setup** after TaterOS opens. Model downloads and voice acceleration are configured inside TaterOS under **Settings -> Models** and **Settings -> Voice Pipeline**.

---

## Post-Install Setup

After Tater is running, open TaterOS and finish the first-run setup:

Create the first administrator login and link it to a Person before opening
settings. Existing installations first sign in with the previous WebUI password
to enter the account migration wizard. Local password login works over HTTP;
passkeys require a trusted HTTPS hostname. See the [account setup guide](docs/accounts.md)
for first-run setup, account recovery, and optional HTTPS setup. Docker users
can create the first administrator directly in their browser without a setup code.

1. Configure your base model in **Settings -> Models -> LLM / Vision**:
   - choose `OpenAI-Compatible API` for a local server such as Ollama, LM Studio, LocalAI, Lemonade, or vLLM
   - choose `llama.cpp GGUF` to load a GGUF model through Tater's native llama.cpp engine
   - for built-in local models, download llama.cpp GGUF models from the Models tab first, then select a downloaded model in the LLM tab
   - for OpenAI-compatible providers, set the endpoint host/port and model name
2. Optional:
   - add more Base servers for round-robin regular AI calls
   - enable `Beast Mode` and set per-head model settings for Astraeus/Hermes

Hydra model settings are saved by TaterOS and used at runtime. Base, Terminal, Beast Mode routing, and Vision can each use llama.cpp or a configured remote provider.

### Local Models

- Use the Models tab to download llama.cpp GGUF files from Hugging Face. The LLM tab lists downloaded models only.
- Model caches live under `agent_lab/models/llm/` by default:
  - `llama-cpp` for GGUF models and matching `mmproj*.gguf` vision projectors
- The Hugging Face browser uses the token saved in **Integration Manager -> Hugging Face** for private/gated models and better Hub rate limits.
- llama.cpp uses the native `llama-server` engine built by setup. It uses GPU offload by default when the installed build supports it. Set `TATER_LLAMA_CPP_N_GPU_LAYERS=0` for CPU-only or `TATER_LLAMA_CPP_SERVER_BIN` to point at a custom llama-server binary.

### Vision

- Vision can use an OpenAI-compatible API, the loaded Base model, or a dedicated local vision model.
- If Base is already loaded and vision-capable, Tater reuses it instead of loading the same model twice.
- Dedicated vision models are managed separately from Base.

### Atom Echo Wake Collection

Original Atom Echo satellites also support wake/close-miss collection and STT
wake verification with updated native firmware. The Atom streams up to 1.5 seconds
from its existing audio history; Tater forwards captures to the configured trainer
and runs the STT check through the selected STT engine. The normal wake training
and verification controls apply. Atom verification uses a fixed 1.5-second
audio window; the shared wait setting still applies. Older Atom firmware leaves
these features off.

### Shared Satellite Wake Recordings

Updated Voice PE, Satellite1, ReSpeaker XVF3800 and S3 Box firmware can share one
recording between STT verification and trainer collection. Verification audio
arrives first; the rest of the full-length trainer clip follows over the existing
connection while the satellite is idle. Existing capture controls and verification
windows are preserved. Atom Echo continues using its bounded 1.5-second transport;
older firmware continues using the existing verification and trainer-upload paths.

### Satellite Displays

Updated Echo GPU screens expose **Conversation Text** under each satellite's
**Display → Appearance & Photos** settings: **Smooth** (default) or **Matrix**
symbol cycling for recognized speech and replies. This is a per-satellite
choice, including changes made on its touchscreen, not a shared voice default.
The selector appears only when the satellite advertises support for it.

### Advanced Notes

- Local context length is configured in **Settings -> Models -> LLM / Vision**.
- Thinking suppression is enabled by default for local providers when supported.
- `run_ui.sh` starts Uvicorn with `--no-access-log` to suppress per-request log spam. Shutdown waits at most eight seconds for long-lived WebSocket and event-stream connections before cancelling them, so a stale satellite or browser connection cannot block a restart. Set `HTMLUI_GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS` to override that connection-drain deadline.

## Development layout

Python implementations are grouped by feature under `tater/`, alongside the
existing Hydra, voice, notification, and Spudex packages. Small root forwarding
modules preserve the import names used by installed Cores, Portals, and Verbas.
See [Python application layout](docs/python_layout.md) for the package map,
compatibility rules, and validation commands.

## License and trademarks

This project is licensed under the [GNU Affero General Public License v3.0](LICENSE).

The Tater name and logo are governed by the [Tater Trademark Policy](TRADEMARKS.md).

Echo and Linux satellites can negotiate wake audio streaming version 3 (`TWA3`).
Its explicit verification and trainer offsets preserve the original wake clip
inside a longer recording, including delayed model agreement. The controller
runs STT when that selected range arrives, then relays the trainer interval
only after the idle-only END. Atom/TWA1, native ESP32-S3/TWA2, and legacy TWV1
remain supported. Existing AEC, Sendspin and command boundary behavior stays
on the satellite; no new setup toggle is needed for timestamp anchoring.

The firmware catalog also recognizes the original M5Stack Atom Echo
(`atom_echo` / `atom-echo`) for native OTA, using its board-specific release
image. Atom USB recovery selects ESP32 and the two smaller 4 MB-layout app
slots; Atom EchoS3R does not match this firmware family.
