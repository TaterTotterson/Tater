/** Presentation routes only. Panel IDs and child IDs retain the existing settings contract. */
export const settingsCategories = [
  { id: "general", label: "General", icon: "sliders", description: "Appearance, personality, avatars, and everyday behavior." },
  { id: "people", label: "People & accounts", icon: "users", description: "Your account, the people Tater knows, and how it recognizes them." },
  { id: "intelligence", label: "Models & intelligence", icon: "brain", description: "Local models, chat routing, vision, media, and Hydra behavior." },
  { id: "voice", label: "Voice & devices", icon: "mic", description: "How Tater hears you, responds, and connects to your rooms." },
  { id: "connections", label: "Connections", icon: "plug", description: "Pair apps and Taters with Spud Link, or use another Tater as your Hub." },
  { id: "access", label: "Privacy & access", icon: "shield", description: "Manage application access, administrator-only tools, and WebUI chat history." },
  { id: "system", label: "System", icon: "server", description: "Manage Redis storage and follow background work and application logs." },
] as const;

export type SettingsCategory = typeof settingsCategories[number]["id"];
export type SettingsPanel = "account" | "general" | "people" | "models" | "hydra" | "esphome" | "redis" | "spudhub" | "misc" | "advanced" | "system" | "logs";
export interface SettingsPage {
  id: string;
  category: SettingsCategory;
  section: string;
  sectionLabel: string;
  panel: SettingsPanel;
  child?: string;
  label: string;
  description: string;
  keywords: string;
}

export const settingsPages: SettingsPage[] = [
  { id: "general", category: "general", section: "general", sectionLabel: "Appearance & identity", panel: "general", label: "Appearance & identity", description: "Color theme, names, personality, chat avatars, and speed statistics.", keywords: "theme color colour blueberry mint grape strawberry username tokens second stats tater first last name style avatar upload" },
  { id: "misc", category: "general", section: "misc", sectionLabel: "Motion & reactions", panel: "misc", label: "Motion & reactions", description: "Popup animations and Discord reaction behavior.", keywords: "misc compotato popup effects animation reduced motion emoji automatic reaction chain cooldown chance minimum message length" },
  { id: "account", category: "people", section: "account", sectionLabel: "Your account", panel: "account", label: "Your account", description: "Your profile, password, passkeys, recovery email, and signed-in devices.", keywords: "user personal settings login authentication security apple google password email recovery codes session sign out" },
  { id: "people", category: "people", section: "people", sectionLabel: "People", panel: "people", label: "People & identities", description: "People, administrator status, instructions, linked identities, and the face gallery.", keywords: "directory face gallery enrollment camera photo capture merge person portal user identity admin instructions" },
  { id: "accounts", category: "people", section: "accounts", sectionLabel: "Login accounts", panel: "account", child: "management", label: "Login accounts", description: "Invite people, manage login access, and configure email recovery.", keywords: "users invitations activate enable disable admin member smtp outgoing mail server public url https legacy shared chat history" },
  { id: "speakerid", category: "people", section: "speakerid", sectionLabel: "Voice profiles", panel: "models", child: "speakerid", label: "Voice profiles", description: "Speaker ID enrollment, recognition, and runtime settings.", keywords: "speaker id voice identity profile enroll threshold recognition model" },
  { id: "emotionid", category: "people", section: "emotionid", sectionLabel: "Emotion ID", panel: "models", child: "emotionid", label: "Emotion ID", description: "Voice-tone classification and prompt hints.", keywords: "emotion id voice tone model classifier confidence runtime" },
  { id: "faceid", category: "people", section: "faceid", sectionLabel: "Face recognition", panel: "models", child: "faceid", label: "Face recognition", description: "Face ID and processing status.", keywords: "face id yunet sface enabled recognition" },
  { id: "models", category: "intelligence", section: "models", sectionLabel: "Model library", panel: "models", child: "huggingface", label: "Model library", description: "Download and manage local llama.cpp GGUF models.", keywords: "huggingface hugging face gguf download remove delete weights quantization local installed library" },
  { id: "routing", category: "intelligence", section: "routing", sectionLabel: "Chat models", panel: "models", child: "routing", label: "Chat models & routing", description: "Base model routes, Tater Open WebUI, Terminal, Beast roles, and runtime tuning.", keywords: "llm base provider server host port api key openai llama cpp context token batch ubatch flash attention gpu offload speculative mtp draft slot thinking decision router tater dual astraeus thanatos hermes beast round robin tater open webui" },
  { id: "vision", category: "intelligence", section: "vision", sectionLabel: "Vision", panel: "models", child: "vision", label: "Vision", description: "Still-image understanding and multimodal runtime.", keywords: "vision image model mmproj multimodal provider runtime" },
  { id: "audio-understanding", category: "intelligence", section: "media", sectionLabel: "Audio & video", panel: "models", child: "audio-understanding", label: "Audio & video", description: "Media understanding for clips and recordings.", keywords: "audio video understanding recording clip model provider" },
  { id: "music-generation", category: "intelligence", section: "media", sectionLabel: "Audio & video", panel: "models", child: "music-generation", label: "Music generation", description: "Manage Tater's local music generation model.", keywords: "ace music flash song soundtrack" },
  { id: "image-generation", category: "intelligence", section: "media", sectionLabel: "Audio & video", panel: "models", child: "image-generation", label: "Images", description: "Create and edit images with local models and manage the gallery.", keywords: "image generation editing gallery flux z-image qwen" },
  { id: "video-generation", category: "intelligence", section: "media", sectionLabel: "Audio & video", panel: "models", child: "video-generation", label: "Video generation", description: "Create short clips from text or an image, track progress, and play saved videos.", keywords: "generate video gallery animation animate photo ltx lightricks fastwan wan mp4" },
  { id: "hydra", category: "intelligence", section: "hydra", sectionLabel: "Hydra", panel: "hydra", label: "Hydra behavior & diagnostics", description: "Conversation history, planning, recovery, metrics, and stored execution data.", keywords: "hydra history context maximum messages shown stored sent llm ledger failure handling plan review astraeus continue incomplete final answers metrics data counters trace clear portal" },
  { id: "wake", category: "voice", section: "voice", sectionLabel: "Voice", panel: "models", child: "wake", label: "Wake word", description: "Wake model and trainer settings for your satellites.", keywords: "wake word phrase hey tater okay trainer train threshold confidence sensitivity" },
  { id: "wake-verifier", category: "voice", section: "voice", sectionLabel: "Voice", panel: "models", child: "wake-verifier", label: "Wake Verifier", description: "Control on-device and STT wake verification for all or individual satellites.", keywords: "wake verifier verification offload stt false wake observe confirm per satellite" },
  { id: "listening", category: "voice", section: "voice", sectionLabel: "Voice", panel: "models", child: "listening", label: "Listening", description: "Speech recognition, processing hardware, VAD, and listening controls.", keywords: "listening speech recognition stt voxtral whisper vad voice activity detection silence microphone hardware cpu gpu language transcription" },
  { id: "speech", category: "voice", section: "voice", sectionLabel: "Voice", panel: "models", child: "speech", label: "Speaking", description: "Reply voices, announcements, voice cloning, and playback.", keywords: "speech speaking reply voice announcement tts pocket wyoming openai clone audio preview rate speed volume pronunciation" },
  { id: "esphome", category: "voice", section: "satellites", sectionLabel: "Satellites", panel: "esphome", child: "satellites", label: "Satellite devices", description: "Pair devices, set rooms and volume, and manage individual satellite settings.", keywords: "esphome satellite pair device room volume led screen display theme clock weather climate brightness s3box voicepe sat1 respeaker echo audio microphone" },
  { id: "firmware", category: "voice", section: "satellites", sectionLabel: "Satellites", panel: "esphome", child: "firmware", label: "Firmware", description: "Official firmware, OTA updates, USB installation, and recovery.", keywords: "firmware update install ota usb recovery version flash linux" },
  { id: "platform", category: "voice", section: "satellites", sectionLabel: "Satellites", panel: "esphome", child: "platform", label: "Shared device settings", description: "Shared satellite behavior and the native voice pipeline.", keywords: "platform settings shared satellite runtime pipeline output chain aec echo cancellation microphone gain noise suppression wake tuning" },
  { id: "stereo", category: "voice", section: "playback", sectionLabel: "Playback", panel: "esphome", child: "stereo", label: "Stereo pairs", description: "Synchronized left and right playback destinations.", keywords: "stereo pair left right speaker playback synchronization group" },
  { id: "airplay", category: "voice", section: "playback", sectionLabel: "Playback", panel: "esphome", child: "airplay", label: "AirPlay input", description: "Send audio from Apple devices to satellites and speaker groups.", keywords: "airplay apple audio input receiver speaker music group" },
  { id: "stats", category: "voice", section: "diagnostics", sectionLabel: "Diagnostics", panel: "esphome", child: "stats", label: "Voice quality", description: "Live voice quality, latency, fallbacks, and per-satellite outcomes.", keywords: "stats statistics diagnostics latency quality fallback outcomes performance" },
  { id: "bluetooth", category: "voice", section: "devices", sectionLabel: "Bluetooth", panel: "esphome", child: "bluetooth", label: "Bluetooth", description: "Set the continuous scanning default and discover and pair nearby devices.", keywords: "bluetooth ble proxy pairing meshtastic devices continuous scanning" },
  { id: "spudhub", category: "connections", section: "spudhub", sectionLabel: "Spud Link", panel: "spudhub", label: "Spud Link", description: "Pair the Tater App and manage linked devices, model routes, and connection policy.", keywords: "spud link hub spudlet little spud tater app iphone ipad android phone mobile qr pair token node coding workspace webui telemetry request preview technical endpoint model routing policy" },
  { id: "advanced", category: "access", section: "advanced", sectionLabel: "Application access", panel: "advanced", label: "Application access", description: "Manage the local application API and satellite developer access.", keywords: "advanced api key generate local application enable default mode direct base hydra tools satellite command developer" },
  { id: "tool-permissions", category: "access", section: "tool-permissions", sectionLabel: "Tool permissions", panel: "advanced", child: "tool-permissions", label: "Tool permissions", description: "Choose which Verbas and built-in media tools require administrator access.", keywords: "admin administrator tool gating admin only plugin verba gate permission kernel" },
  { id: "chat-data", category: "access", section: "chat-data", sectionLabel: "Chat data", panel: "advanced", child: "chat-data", label: "Chat data", description: "Clear WebUI chat history and uploaded chat attachments.", keywords: "clear delete chat history attachments privacy storage" },
  { id: "redis", category: "system", section: "redis", sectionLabel: "Storage", panel: "redis", label: "Storage & encryption", description: "Redis connection, internal migration, encryption, recovery, and storage health.", keywords: "redis database storage server host port username password ssl tls internal external migrate encryption encrypt decrypt recovery health" },
  { id: "system", category: "system", section: "system", sectionLabel: "Background tasks", panel: "system", label: "Background tasks", description: "Live snapshots, scheduled maintenance, process health, and run history.", keywords: "system tasks schedule maintenance process health background run history core snapshots" },
  { id: "logs", category: "system", section: "logs", sectionLabel: "Logs", panel: "logs", label: "Application logs", description: "Live logs with filters, pause, copy, and tail controls.", keywords: "logs debug diagnostic error warning level filter pause copy tail auto scroll" },
];

export function settingsPageForLegacy(panel: unknown, child: unknown = ""): SettingsPage {
  const key = String(panel || "").trim().toLowerCase();
  const sub = String(child || "").trim().toLowerCase();
  if (key === "login" || (key === "general" && sub === "login")) return settingsPages.find(page => page.id === "account")!;
  return settingsPages.find(page => page.panel === key && (page.child || "") === sub)
    || settingsPages.find(page => page.panel === key && page.id === key)
    || settingsPages.find(page => page.panel === key)
    || settingsPages[0];
}

export function searchSettings(query: string): SettingsPage[] {
  const terms = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
  if (!terms.length) return [];
  return settingsPages.filter(page => {
    const category = settingsCategories.find(item => item.id === page.category)!;
    const haystack = `${category.label} ${page.label} ${page.description} ${page.keywords}`.toLowerCase();
    return terms.every(term => haystack.includes(term));
  });
}
