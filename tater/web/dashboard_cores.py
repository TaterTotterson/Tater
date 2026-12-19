"""Small, read-only dashboard projections. Never expose a Core's settings or raw records."""

from __future__ import annotations

from collections import Counter
from datetime import datetime
import hashlib
import json
import logging
import re
import time

logger = logging.getLogger(__name__)
# The original four sections have specialized calendar, camera and weather views.
SPECIAL = {"environment", "personal", "awareness", "guardian"}
TITLES = {"ai_task": "AI Task Scheduler", "rss": "RSS", "tater_tube": "Tater Tube"}
RESERVED = {"voice", "overview", "system", "tater", "surfaces", "hydra"}


def text(value, limit=100):
    if not isinstance(value, (str, int, float)):
        return ""
    return " ".join(str(value).split())[:limit]


def count(value):
    try:
        return max(0, int(value or 0))
    except (ValueError, TypeError, OverflowError):
        return 0


def number(n, singular, plural=None):
    return f"{n:,} {singular if n == 1 else plural or singular + 's'}"


def stamp(ts):
    try:
        return datetime.fromtimestamp(float(ts)).strftime("%b %d, %I:%M %p") if ts else ""
    except (OSError, ValueError, TypeError, OverflowError):
        return ""


def timestamp(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError, OverflowError, OSError):
            return 0.0


def discover(entries, runtime, client):
    """Return only enabled installed Cores. A failed start should still be visible."""
    result = {}
    for entry in entries:
        key = entry.get("key", "")
        if not re.fullmatch(r"[a-zA-Z0-9_]+_core", key) or key == "voice_core":
            continue
        raw = client.get(f"{key}_running")
        enabled = raw.decode() if isinstance(raw, bytes) else str(raw or "")
        running = bool(runtime.is_running(key))
        if enabled.strip().lower() not in ("1", "true", "on", "yes") and (enabled or not running):
            continue
        section_id = key.removesuffix("_core")
        if section_id in RESERVED:
            section_id = key
        title = re.sub(r"(?: Core)?(?: Settings)?$", "", text(entry.get("label"), 64), flags=re.I)
        result[section_id] = {
            "id": section_id, "key": key, "running": running,
            "title": TITLES.get(section_id) or title or section_id.replace("_", " ").title(),
        }
    return result


def _data(summary, stats, items=(), *, warning=False):
    return {"summary": summary, "tone": "warning" if warning else "normal",
            "stats": [{"label": label, "value": value} for label, value in stats.items() if value != ""],
            "items": [{"title": title, "subtitle": subtitle} for title, subtitle in items if title]}


# Adapters for installed Cores that predate get_dashboard_data. Read cached state
# directly so that refreshing the dashboard never builds a full settings editor.
def _ai_task(module, store):
    key = module.REMINDER_DUE_ZSET
    total = store.zcard(key)
    upcoming = store.zrange(key, 0, 3, withscores=True)
    stats = {"Scheduled": total}
    items = []
    load = getattr(module, "_load_reminder", None)
    for rid, due in upcoming:
        task = (load(rid) or {}) if callable(load) else {}
        name = text(task.get("title") or task.get("message") or task.get("task_prompt"), 110)
        items.append((name or "Scheduled task", stamp(due)))
    summary = f"{number(total, 'task')} scheduled."
    if items:
        name, due = items[0]
        summary += f" {name} is next on {due}." if name != "Scheduled task" else f" Next on {due}."
    activity = store.hgetall("ai_task:dashboard") or {}
    failed = 0
    if activity.get("day") == datetime.now().date().isoformat():
        completed, failed = count(activity.get("completed")), count(activity.get("failed"))
        stats.update({"Completed today": completed, "Failed attempts today": failed})
        summary += f" {completed} completed today."
        if failed:
            summary += f" {number(failed, 'attempt')} failed."
    return _data(summary, stats, items, warning=bool(failed))


def _automation(module, store):
    rules = module._load_rules(store)
    history = module._history(store, 50)
    enabled = sum(module._bool(rule.get("enabled"), True) for rule in rules.values())
    success = sum(row.get("status") == "ok" for row in history)
    errors = sum(row.get("status") == "error" for row in history)
    queued = count(module._runtime_get(store).get("queue_depth"))
    summary = f"{enabled} of {len(rules)} automations enabled." if rules else "No automations configured yet."
    if history:
        latest = text(history[0].get("rule_name"), 70) or "Latest automation"
        state = {"ok": "ran successfully", "error": "failed"}.get(history[0].get("status"), "was triggered")
        summary += f" {latest} {state}."
    items = [(text(row.get("rule_name")) or "Automation", " · ".join(filter(None, (
        {"ok": "Successful", "error": "Failed"}.get(row.get("status"), "Triggered"), stamp(row.get("started_at"))))))
        for row in history[:5]]
    return _data(summary, {"Enabled": enabled, "Successful": success, "Errors": errors, "Queued": queued},
                 items, warning=bool(history and history[0].get("status") == "error"))


def _memory(module, store):
    data = store.hgetall("mem:stats:memory_core") or {}
    stats = {"Changes": count(data.get("updated_facts")), "Documents": count(data.get("updated_docs")),
             "Last run": stamp(data.get("last_finished_ts"))}
    if not data.get("run_count"):
        summary = "Waiting for the first memory update."
    elif "added_facts" in data:
        added, updated, removed = (count(data.get(key)) for key in ("added_facts", "revised_facts", "retired_facts"))
        stats.update({"Added": added, "Updated": updated, "Retired": removed})
        summary = f"The last run added {number(added, 'fact')}, updated {updated} and retired {removed}."
        if all(v == 0 for v in (added, updated, removed)):
            summary = "No fact changes on the last run."
    else:
        summary = f"Last run recorded {number(stats['Changes'], 'memory change')}."
    if data.get("last_consolidation_ts"):
        stats["Last cleanup"] = stamp(data["last_consolidation_ts"])
        if "last_cleanup_expired" in data:
            stats["Expired at cleanup"] = count(data["last_cleanup_expired"])
    # Use the same active documents and friendly names as the Memory workspace.
    # An empty extraction cycle says nothing about the memories already saved.
    discover_docs = getattr(module, "_memory_core_doc_discovery", None)
    docs = discover_docs() if callable(discover_docs) else {}
    recent = []
    for profile in (docs.get("users") or []) + (docs.get("rooms") or []):
        owner = text(profile.get("user_name") or profile.get("room_name"), 42)
        for key, fact in ((profile.get("doc") or {}).get("facts") or {}).items():
            value = module.memory_core_value_to_text(fact.get("value"), max_chars=105)
            label = module._memory_core_ui_pretty_key(key)
            if value:
                recent.append((timestamp(fact.get("updated_at")), f"{label} · {value}", owner))
        for event in profile.get("episodes") or []:
            title = text(event.get("summary"), 140)
            if title:
                kind = "Open follow-up" if event.get("status") == "open" else "Experience"
                recent.append((timestamp(event.get("occurred_at")), title, " · ".join(filter(None, [owner, kind]))))
    items = []
    seen = set()
    for ts, title, source in sorted(recent, reverse=True):
        if title.casefold() in seen:
            continue
        seen.add(title.casefold())
        items.append((title, " · ".join(filter(None, [source, stamp(ts)]))))
        if len(items) == 6:
            break
    if docs:
        facts, episodes = count(docs.get("fact_count")), count(docs.get("episode_count"))
        stats = {"Saved facts": facts, "Experiences": episodes, "Open follow-ups": count(docs.get("open_loop_count")),
                 **{k: v for k, v in stats.items() if k not in ("Documents", "Last cleanup")}}
        if items:
            summary = f"{number(facts, 'saved fact')} and {number(episodes, 'experience')}. Latest memory — {items[0][0]}"
        else:
            summary = "No saved memories yet."
    warning = bool(data.get("last_error") or count(data.get("failed_scopes")))
    if warning:
        summary = "The latest Memory run needs attention. " + summary
    return _data(summary, stats, items, warning=warning)


def _meshtastic(module, store):
    snapshot = module._state_snapshot()
    status = snapshot.get("status") or {}
    radio = status.get("local_node") or {}
    name = text(radio.get("long_name") or radio.get("short_name") or status.get("device_name"), 60) or "Radio"
    error = bool(snapshot.get("last_error"))
    if error:
        state = "Refresh failed"
    elif "connected" not in status:
        state = "Connecting"
    else:
        state = "Connected" if status["connected"] else "Disconnected"
    messages = snapshot.get("messages") or []
    nodes = snapshot.get("nodes") or []
    channels = {str(c.get("index", i)): text(c.get("name")) for i, c in enumerate(snapshot.get("channels") or [])}
    summary = {
        "Connecting": "Waiting for the first radio update.",
        "Refresh failed": "Couldn’t refresh the radio. Showing the last known activity.",
        "Connected": f"{name} connected.",
        "Disconnected": f"{name} disconnected.",
    }[state]
    if nodes or messages or state == "Connected":
        summary += f" {number(len(nodes), 'known node')} and {number(len(messages), 'recent message')}."
    items = []
    for row in reversed(messages):
        body = text(row.get("text"), 140)
        if not body:
            continue
        sender = "You" if row.get("direction") == "outbound" else module._display_name(row)
        channel = str(row.get("channel") or 0)
        destination = row.get("to") or {}
        target = destination.get("node_id") if isinstance(destination, dict) else destination
        direct = row.get("is_direct") or row.get("direct") or (target and target != "broadcast")
        route = "Direct" if direct else channels.get(channel) or f"Channel {channel}"
        when = stamp(timestamp(row.get("timestamp") or row.get("received_at") or row.get("created_at")))
        items.append((body, " · ".join(filter(None, [sender, route, when]))))
        if len(items) == 6:
            break
    result = _data(summary, {"Radio": state, "Nodes": len(nodes), "Recent messages": len(messages),
                             "Channels": len(channels), "Last update": stamp(timestamp(snapshot.get("last_refresh"))),
                             "Firmware": text(status.get("firmware_version"))},
                   items, warning=state in ("Disconnected", "Refresh failed"))
    result["connection"] = state
    return result


def _music_speakers(store, targets):
    """Resolve display names from existing registries without discovering or contacting devices."""
    if not targets:
        return ""
    from tater.audio import announcements

    def cached_rows(key, field=None):
        try:
            data = json.loads(store.get(key) or "null")
        except (ValueError, TypeError):
            return []
        if field and isinstance(data, dict):
            data = data.get(field)
        return [row for row in data if isinstance(row, dict)] if isinstance(data, list) else []

    names = {}
    if any(target.startswith("voice_core:") for target in targets):
        for row in cached_rows(announcements.REDIS_VOICE_SATELLITE_REGISTRY_KEY):
            selector = announcements._voice_core_selector_from_row(row)
            names[f"voice_core:{selector}"] = row.get("name") or row.get("friendly_name") or row.get("device_name")
        from tater_voice.stereo_pairs import REDIS_STEREO_PAIRS_KEY, pair_selector
        for row in cached_rows(REDIS_STEREO_PAIRS_KEY, "pairs"):
            selector = pair_selector(row.get("id") or row.get("selector"))
            names[f"voice_core:{selector}"] = row.get("name") or "Stereo pair"
    if any(target.startswith("airplay:") for target in targets):
        from tater.audio.airplay import AIRPLAY_REGISTRY_KEY
        for row in cached_rows(AIRPLAY_REGISTRY_KEY, "rows"):
            names[announcements.airplay_target_value(row.get("id") or row.get("target"))] = row.get("name")
    if any(target.startswith(("integration:", "ha:", "sonos:", "unifi:")) for target in targets):
        from tater.extensions.integrations import INTEGRATION_DEVICE_REGISTRY_CACHE_KEY
        for row in cached_rows(INTEGRATION_DEVICE_REGISTRY_CACHE_KEY, "devices"):
            source = row.get("integration_id")
            device = text(row.get("id") or row.get("ref"), 512)
            names[announcements.integration_target_value(source, device)] = row.get("name")
            prefix = {"homeassistant": "ha", "sonos": "sonos", "unifi_protect": "unifi"}.get(source)
            if prefix:
                names[f"{prefix}:{device.removeprefix('uuid:')}"] = row.get("name")
    labels = [text(names[target], 48) for target in targets if names.get(target)]
    if len(targets) > len(labels):
        labels.append(number(len(targets) - len(labels), "other output" if labels else "output"))
    return ", ".join(labels)


def _music_leaders(values):
    labels = {}
    counts = Counter()
    for value in values:
        if value:
            key = value.casefold()
            labels.setdefault(key, value)
            counts[key] += 1
    highest = max(counts.values(), default=0)
    leaders = [labels[key] for key, n in counts.items() if n == highest]
    if not leaders or (highest == 1 and len(leaders) > 1):
        return ""
    return ", ".join(leaders[:2]) + (f" +{len(leaders) - 2}" if len(leaders) > 2 else "")


def _music(module, store, *, library=None):
    player = module._player(store)
    if library is None:
        catalog = module._catalog(store)
        library = {key.title(): len(catalog.get(key) or []) for key in ("tracks", "albums", "artists")}
    tracks = count(library.get("Tracks"))
    state = str(player.get("status") or "").lower()
    playing = state in ("playing", "paused")
    current = player.get("current") or {}
    title = text(current.get("title")) if playing else ""
    artist = text(current.get("artist") or current.get("album_artist")) if playing else ""
    targets = module._list(player.get("targets") or player.get("target")) if playing else []
    speakers = _music_speakers(store, targets)
    status = state.title() if playing else "Idle"
    subject = " by ".join(filter(None, (title, artist)))
    summary = (f"{status} {subject}" if playing else "No music playing").strip()
    if speakers and state == "playing":
        summary += f" on {speakers}"
    summary += "."
    items = []
    if title:
        items.append({"group": "Now playing" if state == "playing" else "Paused", "title": title,
                      "subtitle": " · ".join(filter(None, (artist, speakers)))})

    now = time.time()
    start = datetime.fromtimestamp(now).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    history = getattr(module, "_listening_history", lambda _: [])(store)
    plays = [(timestamp(row.get("played_at")), row) for row in history if isinstance(row, dict)]
    plays = sorted(((ts, row) for ts, row in plays if 0 < ts <= now), key=lambda play: play[0], reverse=True)
    today = [row for ts, row in plays if ts >= start]
    limit = count(getattr(module, "MAX_HISTORY_EVENTS", 0))
    capped = limit > 0 and len(today) >= limit
    artists = _music_leaders(text(row.get("artist") or row.get("album_artist")) for row in today)
    genres = _music_leaders(text(genre) for row in today for genre in module._list(row.get("genres") or []))
    if today:
        summary += f" {'At least ' if capped else ''}{number(len(today), 'play')} today."
        if artists:
            summary += f" Most played — {artists}."
    elif not playing:
        summary = "No music played today." if hasattr(module, "_listening_history") else summary
        if plays:
            summary += f" Last played — {text(plays[0][1].get('title'))}."
        else:
            summary += f" {number(tracks, 'track')} in the library."

    for ts, row in plays[:6]:
        by = text(row.get("artist") or row.get("album_artist"))
        when = datetime.fromtimestamp(ts).strftime("%I:%M %p").lstrip("0") if ts >= start else stamp(ts)
        items.append({"group": "Recently played", "title": text(row.get("title")) or "Untitled",
                      "subtitle": " · ".join(filter(None, (by, when)))})

    settings = getattr(module, "_settings", lambda _: {})(store)
    if str(settings.get("recommendations_enabled", "true")).strip().lower() not in {"0", "off", "false", "no", "disabled"}:
        picks = getattr(module, "_recommendations", lambda _: {})(store)
        provider = player.get("provider") or settings.get("provider") or "tater_tube"
        if (picks.get("provider") or provider) == provider:
            for mix in (picks.get("playlists") or [])[:3]:
                if isinstance(mix, dict) and text(mix.get("name")) and mix.get("items"):
                    items.append({"group": "Tater Picks", "title": text(mix["name"]),
                                  "subtitle": text(mix.get("description"), 120) or "Recommended mix"})

    stats = {"Player": status, "Plays today": f"{len(today)}+" if capped else len(today),
             "Top artist": artists, "Top genre": genres, "Outputs": len(targets), **library}
    result = _data(summary, stats)
    result.update(items=items, subtitle="Today’s listening and recommended mixes")
    return result


def _rss(module, store):
    feeds = module.get_all_feeds(store) or {}
    enabled = {key for key, cfg in feeds.items() if cfg.get("enabled")}
    data = store.hgetall("rss:runtime") or {}
    posted = count(data.get("posted_count"))
    now = time.time()
    start = datetime.fromtimestamp(now).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    allowed = {hashlib.sha256(url.encode()).hexdigest() for url in enabled}
    groups = {}
    try:
        headlines = json.loads(data.get("dashboard_headlines") or "[]")
    except (ValueError, TypeError):
        headlines = []
    for row in headlines if isinstance(headlines, list) else []:
        if not isinstance(row, dict) or text(row.get("feed")) not in allowed:
            continue
        published, title = timestamp(row.get("published")), text(row.get("title"), 160)
        if title and start <= published <= now:
            groups.setdefault(row["feed"], []).append((published, title, text(row.get("source"), 72)))
    total = sum(map(len, groups.values()))
    stats = {"Stories today": total, "Enabled feeds": len(enabled), "Feeds with stories": len(groups),
             "Last check": stamp(data.get("last_finished_ts")), "Posts last check": posted}
    items, roundup = [], []
    # Give every reporting feed space before adding more headlines from busy sources.
    share = max(1, min(30, 90 // max(1, len(groups))))
    for rows in sorted(groups.values(), key=max, reverse=True):
        rows.sort(reverse=True)
        ts, headline, source = rows[0]
        source = source or f"Feed {len(items) + 1}"
        items.append((headline, f"{source} · {number(len(rows), 'story', 'stories')} · {stamp(ts)}"))
        roundup.append({"source": source, "count": len(rows), "headlines": [r[1] for r in rows[:share]]})
    if items:
        summary = f"{number(total, 'story', 'stories')} today across {number(len(groups), 'feed')}. Latest — {items[0][0]}"
    elif not enabled:
        summary = "No RSS feeds are enabled."
    elif "dashboard_headlines" not in data:
        summary = f"{number(len(enabled), 'feed')} enabled. {number(posted, 'new post')} on the last check."
        stats.pop("Stories today")
        stats.pop("Feeds with stories")
    else:
        summary = f"No stories published today across {number(len(enabled), 'enabled feed')} yet."
    if data.get("status") == "error":
        summary = "Some feeds could not be checked. " + summary
    result = _data(summary, stats, items, warning=data.get("status") == "error")
    result.update(roundup=roundup, feed_ids=sorted(allowed), subtitle="Today’s roundup · Latest story from each feed")
    return result


def _tube(module, store):
    cfg = module._settings(store)
    if not module._paired(cfg):
        return _data("Pair Tater Tube to see playback and recommendations.", {"Server": "Not paired"})
    runtime = module._runtime(store)
    context = module._load_json(store, module.CONTEXT_KEY, {})
    picks = module._load_json(store, module.RECOMMENDATIONS_KEY, {}).get("items") or []
    # The combined activity list can be dominated by Music Core. Read the server
    # events directly so a burst of songs cannot crowd out actual playback.
    events = context.get("events") or []
    now = time.time()
    start = datetime.fromtimestamp(now).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    played = {}
    previous = None
    for row in events:
        if not isinstance(row, dict) or row.get("media_type") in {"music", "module", "session", "game"}:
            continue
        when = module._event_timestamp(row)
        if not 0 < when <= now:
            continue
        meta = module._event_metadata(row)
        action = text(meta.get("action") or row.get("state")).lower()
        if action not in {"play", "playing", "played", "started", "progress", "paused", "resumed", "stopped", "completed", "watched"}:
            continue
        title = text(row.get("title"))
        series = text(row.get("series_title"))
        if not title:
            continue
        if series and series.casefold() not in title.casefold():
            title = f"{series} · {title}"
        if when < start:
            if not previous or when > previous[0]:
                previous = (when, title)
            continue
        key = (row.get("source"), row.get("media_id") or title.casefold())
        if key not in played or played[key][0] < when or (played[key][0] == when and action == "completed"):
            played[key] = (when, title, "Finished" if action == "completed" else "Played")
    history = sorted(played.values(), reverse=True)
    items = [(title, f"{label} today · {datetime.fromtimestamp(ts):%I:%M %p}") for ts, title, label in history]
    if history:
        summary = f"{number(len(history), 'title')} played today. Most recent — {history[0][1]}."
    else:
        summary = "No playback recorded today."
        if previous:
            items.append((previous[1], f"Last played · {stamp(previous[0])}"))
    recommendations = [text(row.get("title")) for row in picks if isinstance(row, dict) and text(row.get("title"))]
    if recommendations:
        summary += f" Tater Pick — {recommendations[0]}."
        items.extend((title, "Tater Pick") for title in recommendations[:3])
    warning = bool(runtime.get("last_error"))
    if warning:
        summary = "Sync needs attention. " + summary
    result = _data(summary, {"Played today": len(history), "Tater Picks": len(recommendations),
                             "Last sync": stamp(timestamp(runtime.get("last_sync_at") or context.get("synced_at")))},
                   items, warning=warning)
    result["subtitle"] = "Today’s playback and Tater Picks"
    return result


def _reachy(module, store):
    devices = module._connected_reachys()
    updates = sum(not row.get("settings_supported") for row in devices)
    summary = f"{len(devices)} connected, {len(devices) - updates} ready."
    if updates:
        summary += f" {updates} need a firmware update." if updates != 1 else " One needs a firmware update."
    items = [(module._device_name(row), "Ready" if row.get("settings_supported") else "Update needed") for row in devices]
    return _data(summary, {"Connected": len(devices), "Ready": len(devices) - updates, "Update needed": updates},
                 items, warning=bool(updates))


_ADAPTERS = {"ai_task": _ai_task, "automation": _automation, "memory": _memory, "meshtastic": _meshtastic,
             "music": _music, "rss": _rss, "tater_tube": _tube, "reachy": _reachy}


def section(info, runtime, store, *, previous=None):
    """Only the fields below may leave a dashboard provider."""
    sid, key = info["id"], info["key"]
    row = {"id": sid, "title": info["title"], "source": key, "direct": True, "subtitle": "Core activity",
           "summary": "This Core is enabled but isn’t running.", "stats": [], "items": [], "tone": "warning"}
    if not info["running"]:
        row["stopped"] = True
        return row
    try:
        module = runtime._import_module(key, reload_module=False)
        provider = getattr(module, "get_dashboard_data", None)
        if callable(provider):
            data = provider(redis_client=store, core_key=key)
        elif sid == "music" and previous:
            # Reuse the snapshot's library counts so opening Music never reloads
            # the full catalog just to check the current song.
            library = {s["label"]: s["value"] for s in previous.get("stats") or []
                       if s.get("label") in ("Tracks", "Artists", "Albums")}
            data = _music(module, store, library=library or None)
        elif sid in _ADAPTERS:
            data = _ADAPTERS[sid](module, store)
        else:
            data = _data("Running.", {"Status": "Running"})
        if not isinstance(data, dict):
            raise ValueError("Invalid dashboard data")
        stats = [{"label": text(s.get("label"), 42), "value": text(s.get("value"), 70)}
                 for s in (data.get("stats") or [])[:8] if isinstance(s, dict) and text(s.get("label")) and text(s.get("value"))]
        limit = {"rss": 100, "tater_tube": 100, "music": 10}.get(sid, 6) if not callable(provider) else 6
        items = [{"title": text(s.get("title"), 160), "subtitle": text(s.get("subtitle"), 120),
                  **({"group": text(s["group"], 40)} if sid == "music" and s.get("group") else {})}
                 for s in (data.get("items") or [])[:limit] if isinstance(s, dict) and text(s.get("title"))]
        if not callable(provider) and sid == "meshtastic":
            row["connection"] = data["connection"]
        if not callable(provider) and sid == "rss":
            row["roundup"] = data["roundup"]
            row["feed_ids"] = data["feed_ids"]
        row.update(summary=text(data.get("summary"), 260) or "Running.", stats=stats, items=items,
                   subtitle=text(data.get("subtitle"), 100) or "Core activity",
                   tone="warning" if data.get("tone") == "warning" else "normal")
    except Exception as exc:
        logger.warning("Dashboard unavailable for %s (%s)", key, type(exc).__name__)
        row["summary"] = "Couldn’t read the latest activity. Check this Core in Settings."
    return row
