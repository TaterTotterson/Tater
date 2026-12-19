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

**Tater is a local-first AI assistant for your home.** Ask what’s on your calendar, dim the lights, or create a song. Use your browser, your phone, or a voice satellite in any room.

Run a model on your computer with **llama.cpp** or connect to a server you already use, such as **Ollama** or **LM Studio**.

**[Install](#install-tater)** · [First chat](#start-your-first-chat) · [Phone app](#little-spud-companion-app) · [Voice satellites](#tater-voice-satellites) · [Models and media](#models-and-media)

<a name="installation"></a>

## Install Tater

Pick the computer or server that will run Tater. You can connect phones and speakers to it later.

<a name="1-create-persistent-storage"></a><a name="2-start-tater"></a><a name="3-open-tateros"></a>
<a name="1-download-tater"></a><a name="2-run-setup"></a><a name="3-start-tater"></a>

| Your system | Get started |
| --- | --- |
| <a name="macos-app-installation"></a>Mac | [Download the app](https://taterassistant.com) · [Install on macOS](docs/installation.md#macos-app-installation) |
| <a name="docker-installation"></a>Linux server | [Docker setup](docs/installation.md#docker-installation) · [CPU](docs/installation.md#cpu-docker) · <a name="nvidia-docker"></a>[NVIDIA](docs/installation.md#nvidia-docker) · <a name="amd-docker"></a>[AMD](docs/installation.md#amd-docker) |
| <a name="unraid-installation"></a>Unraid | [Install from Community Apps](docs/installation.md#unraid-installation) |
| <a name="home-assistant-installation"></a>Home Assistant | [Install the Tater add-on](docs/installation.md#home-assistant-installation) |
| <a name="satellite1-raspberry-pi-tater-embedded"></a>Raspberry Pi Zero 2 W with a Satellite1 HAT | [Flash Tater Embedded](docs/installation.md#satellite1-raspberry-pi-tater-embedded) |
| <a name="local-installation"></a>Linux or macOS from source | [Run the setup script](docs/installation.md#local-installation) |

<a name="post-install-setup"></a>

## Start your first chat

1. **Open TaterOS.** The Mac app opens it for you. If you installed Tater on a server, open `http://<server-ip>:8501` in a browser on your network.
2. **Create your administrator account** and link it to your profile in People. If you previously used a shared password, [sign in with it to migrate your account](docs/accounts.md#first-administrator).
3. **Choose a chat model** in **Settings → Models & intelligence**. [Download a local model or connect to a server](docs/models_and_media.md#chat-models).
4. **Open Chat** and try asking “What can I make for dinner with potatoes, eggs, and cheese?”

You can also connect Tater to Discord, Home Assistant, HomeKit, IRC, macOS, Matrix, Meshtastic, Telegram, and XBMC4Xbox through **Portals**.

## Little Spud companion app

Use Little Spud to chat, dictate requests, hear replies, and get notifications on iOS or Android.

On your Tater hub, open **Settings → Connections → Spud Link → Pair devices**. Choose **Tater App** and scan the QR code with Little Spud.

<p>
  <a href="https://apps.apple.com/app/little-spud/id6781400718">
    <img alt="Download Little Spud on the App Store" src="https://img.shields.io/badge/App%20Store-Download%20Little%20Spud-0D96F6?style=for-the-badge&logo=apple&logoColor=white" />
  </a>
  <a href="https://play.google.com/store/apps/details?id=com.tatertotterson.littlespud.android">
    <img alt="Download Little Spud on Google Play" src="https://img.shields.io/badge/Google%20Play-Download%20Little%20Spud-34A853?style=for-the-badge&logo=googleplay&logoColor=white" />
  </a>
</p>

## Tater voice satellites

A voice satellite lets you talk to Tater from another room. Install the firmware for your device, then [pair it with Tater](docs/voice_satellites.md#pair-a-satellite).

| Your hardware | Firmware or runtime |
| --- | --- |
| Voice PE, Satellite1, ReSpeaker XVF3800 or ESP32-S3-BOX-3 | [Tater Native Firmware](https://github.com/TaterTotterson/Tater-Native-Firmware) |
| Original M5Stack Atom Echo (experimental) | [Tater Native Firmware](https://github.com/TaterTotterson/Tater-Native-Firmware) |
| Satellite1 HAT + Raspberry Pi | [Tater SAT1 RPi](https://github.com/TaterTotterson/Tater-SAT1-RPi) |
| Supported, unlocked Amazon Echo, Dot, Show or Spot | [Tater Echo Firmware](https://github.com/TaterTotterson/Tater-Echo-Firmware) |
| Linux computer or Raspberry Pi with a microphone and speaker | [Tater Linux Satellite](https://github.com/TaterTotterson/Tater-Linux-Satellite) |
| ThirdReality Voice & Music Assistant (S420) | [Tater ThirdReality Voice Firmware](https://github.com/TaterTotterson/Tater-ThirdReality-Voice-Firmware) |

<a name="ethernet-and-poe-adapters"></a>[Ethernet and PoE](docs/voice_satellites.md#ethernet-and-poe-adapters) · <a name="atom-echo-wake-collection"></a>[Atom Echo](docs/voice_satellites.md#atom-echo-wake-collection) · <a name="shared-satellite-wake-recordings"></a>[Wake recordings](docs/voice_satellites.md#shared-satellite-wake-recordings) · <a name="satellite-displays"></a>[Display settings](docs/voice_satellites.md#satellite-displays)

### Home Assistant Bridge

Already use Home Assistant? The [Home Assistant Bridge](https://github.com/TaterTotterson/Tater-Home-Assistant-Satellites) connects your satellites to Assist or Mini-Tater without installing the full Tater app.

## Models and media

<a name="decision-routing"></a>[Tater Dual](docs/models_and_media.md#decision-routing) helps Tater decide when to answer directly or use a tool. It downloads about 108 MB on first startup and currently supports English. If you usually speak another language, turn it off in **Decision Router**.

To create something, enable a model in **Settings → Models & intelligence → Audio & video**. Tater shows download progress and adds the tool for you.

| Choose | Try asking |
| --- | --- |
| <a name="music-generation"></a>[Music generation](docs/models_and_media.md#music-generation) | “Make a jazz jingle for my coffee shop.” |
| <a name="images"></a>[Images](docs/models_and_media.md#images) | “Paint a watercolor postcard of the coast.” |
| <a name="video-generation"></a>[Video generation](docs/models_and_media.md#video-generation) | Attach a photo and ask “Animate the waves for three seconds.” |

<a name="local-models"></a>[Local model settings](docs/models_and_media.md#local-models) · <a name="vision"></a>[Vision](docs/models_and_media.md#vision) · [Media setup](docs/models_and_media.md#create-media)

<a name="advanced-notes"></a>

## For developers

<a name="development-layout"></a>[Python project layout](docs/python_layout.md) · [Using media tools in a Verba](docs/models_and_media.md#calling-media-tools-from-a-verba) · [Satellite API access](docs/native_satellite_access.md#api-access)

## License and trademarks

This project is licensed under the [GNU Affero General Public License v3.0](LICENSE).

The Tater name and logo are governed by the [Tater Trademark Policy](TRADEMARKS.md).
