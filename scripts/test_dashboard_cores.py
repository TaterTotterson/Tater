"""Dashboard snapshots and briefs, with no live devices, feeds or inference."""

import hashlib
import json
from datetime import date, datetime
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from tater.web import application as app, dashboard_cores as cores
from tater.web.schemas import DashboardSettingsRequest


class Store:
    def __init__(self):
        self.values = {}
        self.hashes = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value

    def hdel(self, key, *fields):
        for field in fields:
            self.hashes.get(key, {}).pop(field, None)

    def hgetall(self, key):
        return self.hashes.get(key, {})

    def hget(self, key, field):
        return self.hgetall(key).get(field)

    def zcard(self, key):
        return 2

    def zrange(self, *args, **kwargs):
        return [("private-task-id", 1761110000), ("second", 1761120000)]


class DashboardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = Store()
        playback_time = time.time()
        self.store.hashes.update({
            "mem:stats:memory_core": {"run_count": "4", "updated_facts": "7", "added_facts": "4",
                                      "revised_facts": "2", "retired_facts": "1", "content": "private-memory"},
            "ai_task:dashboard": {"day": date.today().isoformat(), "completed": "2", "failed": "1"},
            "rss:runtime": {"posted_count": "2", "last_finished_ts": "1761110000", "last_error": "private-url",
                            "dashboard_headlines": json.dumps([
                                {"feed": hashlib.sha256(b"news").hexdigest(), "title": "Local weather bulletin",
                                 "source": "Local News", "published": time.time()},
                                {"feed": hashlib.sha256(b"news").hexdigest(), "title": "private-old", "published": 123},
                                {"feed": hashlib.sha256(b"off").hexdigest(), "title": "private-disabled-feed", "published": time.time()},
                            ])},
        })
        self.modules = {
            "memory": SimpleNamespace(),
            "ai_task": SimpleNamespace(REMINDER_DUE_ZSET="reminders:due"),
            "meshtastic": SimpleNamespace(_state_snapshot=lambda: {"status": {"connected": True, "key": "private-key"},
                "messages": [{"body": "private-dm"}], "nodes": [{"name": "private-node-name"}]}),
            "automation": SimpleNamespace(_load_rules=lambda s: {"1": {"enabled": True}}, _bool=lambda v, d: bool(v),
                _history=lambda s, n: [{"rule_name": "Kitchen lights", "status": "error", "error": "private-message"}],
                _runtime_get=lambda s: {"queue_depth": 3}),
            "music": SimpleNamespace(_player=lambda s: {"status": "playing", "targets": ["one", "two"],
                "current": {"title": "Song", "artist": "Example", "path": "private-file"}}, _list=list,
                _catalog=lambda s: {"tracks": [1, 2, 3]}),
            "tater_tube": SimpleNamespace(_settings=lambda s: {"token": "private-token"}, _paired=lambda cfg: True,
                _runtime=lambda s: {}, CONTEXT_KEY="context", RECOMMENDATIONS_KEY="picks",
                _event_timestamp=lambda row: row["occurred_at"], _event_metadata=lambda row: row.get("metadata", {}),
                _load_json=lambda *args: {"events": [
                    {"title": "The lake", "state": state, "occurred_at": playback_time, "media_id": "lake"}
                    for state in ["started", "progress", "completed"]] + [
                    {"title": "private-app", "media_type": "module", "state": "started", "occurred_at": time.time()},
                    {"title": "private-music", "media_type": "music", "state": "started", "occurred_at": time.time()},
                    {"title": "private-older", "state": "started", "occurred_at": 125}],
                    "items": [{"title": "A film", "reason": "private-profile"}]}),
            "rss": SimpleNamespace(get_all_feeds=lambda s: {"news": {"enabled": True}, "off": {"enabled": False}}),
            "reachy": SimpleNamespace(_connected_reachys=lambda: [{"settings_supported": False}],
                                      _device_name=lambda r: "Desk"),
        }
        self.provider = Mock(return_value={"summary": "Studio ready.", "stats": [{"label": "Count", "value": 0}],
            "items": [{"title": "Preview", "subtitle": "Available", "detail": "private-fields"}],
            "settings": {"token": "private-key"}})
        self.modules["studio"] = SimpleNamespace(get_dashboard_data=self.provider)
        self.modules["old"] = SimpleNamespace(get_htmlui_tab_data=Mock(side_effect=AssertionError("Loaded editor")))
        self.entries = [{"key": sid + "_core", "label": sid.title() + " Core Settings"} for sid in self.modules]
        self.entries.append({"key": "disabled_core"})
        def get_module(key, **kwargs):
            return self.modules[key.removesuffix("_core")]
        self.runtime = SimpleNamespace(is_running=lambda key: key != "disabled_core", _import_module=get_module)
        self.registry = self.enterContext(patch.object(app.core_registry_module, "refresh_core_registry", return_value=self.entries))
        self.enterContext(patch.object(app, "core_runtime", self.runtime))
        self.enterContext(patch.object(app, "redis_client", self.store))
        self.enterContext(patch.object(app, "health", return_value={"ok": True, "restore_summary": "private-health"}))
        for name in ("_dashboard_updates_snapshot", "_chat_job_counts_with_breakdown",
                     "get_llm_call_runtime_summary", "get_vision_call_runtime_summary"):
            self.enterContext(patch.object(app, name, return_value={}))
        self.enterContext(patch.object(app, "_dashboard_esphome_payload", return_value={"stats": [{"label": "Connected", "value": 4}]}))
        self.enterContext(patch.object(app, "_dashboard_schedule_brief_refresh"))
        self.enterContext(patch.object(app, "_dashboard_primary_llm_client_kwargs", return_value={}))

    async def test_all_new_cores_have_summaries_and_only_safe_data_leaves_each_core(self):
        data = await app._dashboard_payload(refresh_snapshot=True)
        self.registry.assert_called_once()
        self.provider.assert_called_once_with(redis_client=self.store, core_key="studio_core")
        self.modules["old"].get_htmlui_tab_data.assert_not_called()
        self.assertNotIn("private-", json.dumps(data))
        self.assertNotIn("private-", self.store.get(app.DASHBOARD_SNAPSHOT_KEY))
        rows = {row["id"]: row for row in data["sections"]}
        self.assertEqual(set(rows), set(self.modules) | {"voice"})
        self.assertEqual(rows["studio"]["stats"][0]["value"], "0")
        self.assertEqual(rows["rss"]["items"][0]["title"], "Local weather bulletin")
        self.assertEqual(rows["tater_tube"]["items"][1]["title"], "A film")
        self.assertIn("1 title played today", rows["tater_tube"]["summary"])
        self.assertEqual(rows["tater_tube"]["items"][0]["title"], "The lake")
        self.assertIn("Finished today", rows["tater_tube"]["items"][0]["subtitle"])
        self.assertEqual(rows["tater_tube"]["items"][1]["subtitle"], "Tater Pick")
        self.assertEqual(rows["automation"]["tone"], "warning")
        brief = {row["id"]: row["text"] for row in data["briefs"]}
        for key, expected in {"music": "2 outputs", "memory": "added 4", "reachy": "firmware update",
                              "ai_task": "2 completed", "rss": "1 story today", "meshtastic": "1 recent message",
                              "old": "Running.", "studio": "Studio ready."}.items():
            self.assertIn(expected, brief[key])
        self.assertTrue(set(rows).issubset(brief))

    async def test_visibility_is_applied_before_loading_and_cannot_reuse_a_hidden_brief(self):
        before = app._dashboard_build_snapshot()
        context = app._dashboard_brief_contexts(before)[0]
        old = {"id": "overview", "text": "Studio ready.", "scope": context["scope"], "updated_at": 50}
        app._dashboard_save_brief(old)
        self.provider.reset_mock()
        self.store.set("music_core_running", "false")
        data = await app.dashboard_settings(DashboardSettingsRequest(hidden_sections=["studio", "voice"]))
        self.provider.assert_not_called()
        self.assertFalse(set(row["id"] for row in data["sections"]) & {"music", "studio", "voice"})
        self.assertIn("studio", [row["id"] for row in data["settings"]["sections"]])
        self.assertNotIn("Studio ready.", json.dumps(data))
        app._dashboard_save_brief(old)  # Simulate an old background generation finishing after Save.
        app._dashboard_save_snapshot(before)
        again = await app._dashboard_payload()
        self.assertNotIn("Studio ready.", json.dumps(again))
        self.assertNotIn("studio", [row["id"] for row in again["sections"]])
        self.assertEqual(set(again["settings"]["hidden_sections"]), {"voice", "studio"})
        self.provider.assert_not_called()
        restored = await app.dashboard_settings(DashboardSettingsRequest(hidden_sections=[]))
        self.assertIn("studio", [row["id"] for row in restored["sections"]])

    async def test_one_broken_provider_does_not_expose_errors_or_break_other_sections(self):
        self.provider.side_effect = RuntimeError("private-url")
        rows = {row["id"]: row for row in app._dashboard_build_snapshot()["sections"]}
        self.assertEqual(rows["studio"]["tone"], "warning")
        self.assertNotIn("private-", json.dumps(rows))
        self.assertIn("Song", rows["music"]["summary"])

    async def test_music_counts_starts_once_per_play_and_uses_cached_speaker_labels(self):
        music = self.modules["music"]
        today = datetime(2026, 1, 12).timestamp()
        music._listening_history = lambda _: [
            {"title": "Yesterday", "played_at": today - 1, "artist": "Older"},
            {"title": "One", "artist": "Dawn", "genres": ["Pop"], "played_at": today, "person_id": "private-id"},
            {"title": "Two", "artist": "Noon", "genres": ["Jazz"], "played_at": today + 80},
            {"title": "One", "artist": "DAWN", "genres": ["pop"], "played_at": today + 180},
            {"title": "private-future", "played_at": today + 400},
        ]
        music._catalog = Mock(return_value={"tracks": [1, 2], "artists": ["Noon", "Dawn"]})
        music._recommendations = lambda _: {"playlists": [
            {"name": "Morning mix", "description": "Start the day", "items": [{"id": "private-song"}]}]}
        music._target_options = Mock(side_effect=AssertionError("Speaker discovery is not permitted"))
        player = {"status": "playing", "targets": ["voice_core:native:private-id", "voice_core:stereo:private-pair"],
                  "current": {"title": "One", "artist": "Dawn"}}
        music._player = lambda _: player
        self.store.set("tater:voice:satellites:registry:v1", json.dumps([
            {"selector": "native:private-id", "name": "Kitchen", "host": "private-host"}]))
        self.store.set("tater:voice:stereo_pairs:v1", json.dumps({"pairs": [{"id": "private-pair", "name": "Den"}]}))
        info = {"id": "music", "key": "music_core", "title": "Music", "running": True}
        with patch.object(cores.time, "time", return_value=today + 300):
            section = cores.section(info, self.runtime, self.store)
            snapshot = {"sections": [section]}
            stats = {s["label"]: s["value"] for s in section["stats"]}
            self.assertEqual(stats["Plays today"], "3")
            self.assertEqual(stats["Top artist"].casefold(), "dawn")
            self.assertEqual(stats["Top genre"].casefold(), "pop")
            self.assertIn("Kitchen, Den", section["summary"])
            self.assertEqual(section["items"][0]["group"], "Now playing")
            self.assertEqual([r["title"] for r in section["items"] if r["group"] == "Recently played"],
                             ["One", "Two", "One", "Yesterday"])
            self.assertEqual(section["items"][-1]["title"], "Morning mix")
            self.assertEqual(section["items"][-1]["group"], "Tater Picks")
            brief = app._dashboard_overview_context_data(snapshot)
            self.assertIn("3 plays today", json.dumps(brief))
            self.assertNotIn("private-", json.dumps([brief, section]))
            player["status"] = "paused"
            app._dashboard_refresh_live_sections(snapshot)
            refreshed = next(s for s in snapshot["sections"] if s["id"] == "music")
            self.assertEqual(refreshed["items"][0]["group"], "Paused")
            music._catalog.assert_called_once()
            music._target_options.assert_not_called()

    def test_music_limits_and_recommendation_settings(self):
        music = self.modules["music"]
        music._player = lambda _: {"status": "stopped", "current": {"title": "private-stopped"}}
        music._recommendations = Mock(return_value={"provider": "old", "playlists": [
            {"name": "private-outdated", "items": [{}]}]})
        music._settings = lambda _: {"recommendations_enabled": "false"}
        music.MAX_HISTORY_EVENTS = 2
        music._listening_history = lambda _: [{"title": "One", "played_at": time.time() - 1}] * 2
        with patch.object(cores.time, "time", return_value=datetime(2026, 1, 12, 12).timestamp()):
            section = cores._music(music, self.store)
        self.assertIn("At least 2 plays today", section["summary"])
        music._recommendations.assert_not_called()
        music._settings = lambda _: {"recommendations_enabled": "true"}
        music._listening_history = lambda _: []
        section = cores._music(music, self.store)
        self.assertIn("No music played today", section["summary"])
        self.assertNotIn("private-", json.dumps(section))
        self.assertFalse(section["items"])

    async def test_no_extra_ai_calls_for_direct_briefs_or_for_unchanged_inputs(self):
        contexts = app._dashboard_brief_contexts(app._dashboard_build_snapshot())
        manager = MagicMock()
        chat = manager.__aenter__.return_value.chat = AsyncMock(return_value={"message": {"content": json.dumps({
            "briefs": [{"id": c["id"], "text": "Brief"} for c in contexts],
        })}})
        with patch.object(app, "get_llm_client_from_env", return_value=manager) as llm:
            await app._dashboard_generate_briefs(contexts, brief_id="memory")
            llm.assert_not_called()
            rows = await app._dashboard_generate_briefs(contexts)
            self.assertEqual({row["id"] for row in rows}, {"system", "overview", "voice", "rss"})
            chat.assert_awaited_once()
            prompt = chat.await_args.args[0][1]["content"]
            self.assertNotIn("private-", prompt)
            self.assertIn("Local weather bulletin", prompt)
            self.assertIn("Studio ready.", prompt)
            cache = app._dashboard_cache_rows()
            changed = app._dashboard_brief_contexts(app._dashboard_build_snapshot())
            self.assertEqual(app._dashboard_stale_brief_ids(changed, cache, now=1e12, ttl_seconds=300), [])
            self.provider.return_value = {"summary": "Studio closed."}
            changed = app._dashboard_brief_contexts(app._dashboard_build_snapshot())
            self.assertEqual(app._dashboard_stale_brief_ids(changed, cache, now=1e12, ttl_seconds=300), ["overview"])
            self.assertEqual(app._dashboard_stale_brief_ids(changed, cache, now=1e12, ttl_seconds=0), [])
            await app._dashboard_generate_briefs(changed, brief_id="overview")
            data = json.loads(chat.await_args.args[0][1]["content"])["briefs"][0]["data"]
            self.assertEqual(data["changed_sections"], ["studio"])

    def test_existing_cores_keep_details_and_enabled_cores_waiting_to_start_are_visible(self):
        keys = list(cores.SPECIAL)
        self.entries.extend({"key": key + "_core"} for key in keys)
        self.modules.update({key: SimpleNamespace() for key in keys})
        self.runtime.is_running = lambda k: k not in {"memory_core", "disabled_core"}
        self.store.set("memory_core_running", b"true")
        with (patch.object(app, "_discover_core_webui_tabs", return_value=[{"core_key": k + "_core"} for k in keys]),
              patch.object(app, "_load_surface_htmlui_tab_payload", return_value={"stats": [], "items": []}),
              patch.object(app, "_dashboard_personal_settings", return_value={"person_id": "first"}),
              patch.object(app, "_dashboard_personal_calendar_payload", return_value={}),
              patch.object(app, "_dashboard_awareness_events_summary", return_value={})):
            snap = app._dashboard_build_snapshot()
        self.assertEqual(snap["personal_section"]["person_id"], "first")
        self.assertIn("event_summary", snap["awareness_section"])
        rows = {row["id"]: row for row in snap["sections"]}
        self.assertTrue(cores.SPECIAL.issubset(rows))
        self.assertEqual(rows["memory"]["tone"], "warning")
        self.assertEqual(len(rows), len(snap["sections"]))

    def test_rolling_window_times_do_not_force_new_llm_work(self):
        a = {"local_time": {"greeting": "Good morning", "date": "Tuesday", "time": "09:30"},
             "event_summary": {"start": "a", "end": "b", "event_count": 1}}
        before = app._dashboard_fingerprint(a)
        a["local_time"]["time"] = "09:45"
        a["event_summary"]["end"] = "c"
        self.assertEqual(before, app._dashboard_fingerprint(a))
        a["event_summary"]["event_count"] = 2
        self.assertNotEqual(before, app._dashboard_fingerprint(a))

    async def test_startup_cannot_generate_or_cache_an_empty_home(self):
        with patch.dict(app.bootstrap_state, restore_complete=False, restore_in_progress=True):
            self.assertTrue((await app._dashboard_payload(refresh_briefs=True))["starting"])
            await app._system_task_dashboard_snapshot()
            await app._system_task_dashboard_briefs()
            self.registry.assert_not_called()
            app._dashboard_schedule_brief_refresh.assert_not_called()
            self.assertNotIn(app.DASHBOARD_SNAPSHOT_KEY, self.store.values)
        old = app._dashboard_build_snapshot()
        old["health"].update(cores_running=0, portals_running=0)
        for c in app._dashboard_brief_contexts(old)[:2]:
            app._dashboard_save_brief({"id": c["id"], "updated_at": time.time(), "scope": c["scope"],
                                       "text": "No cores running", "mode": "generated"})
        app.health.return_value = {"ok": True, "cores_running": 10, "portals_running": 6}
        result = await app._dashboard_payload(refresh_snapshot=True)
        self.assertNotIn("No cores running", json.dumps(result))
        self.assertTrue({"system", "overview"}.issubset(result["brief_refresh"]["stale_ids"]))

    async def test_radio_waits_for_worker_then_tracks_the_live_connection(self):
        radio = self.modules["meshtastic"]
        state = {"status": {}}
        radio._state_snapshot = lambda: state
        radio._display_name = lambda message: "Radio club"
        async def current():
            payload = await app._dashboard_payload()
            return next(s for s in payload["sections"] if s["id"] == "meshtastic")
        first = await current()
        self.assertEqual(first["connection"], "Connecting")
        self.assertEqual(first["tone"], "normal")
        state["status"] = {"connected": True, "local_node": {"long_name": "Home"}}
        state["messages"] = [{"text": "All clear", "to": {"node_id": "broadcast"}}]
        active = await current()
        self.assertEqual(active["connection"], "Connected")
        self.assertEqual(active["items"][0]["title"], "All clear")
        state["last_error"] = "private-address"
        self.assertEqual((await current())["connection"], "Refresh failed")
        state["last_error"] = ""
        state["status"]["connected"] = False
        self.assertEqual((await current())["connection"], "Disconnected")
        self.registry.assert_called_once()

    async def test_recent_memories_survive_empty_cycle_and_manual_brief_uses_new_data(self):
        await app._dashboard_payload()
        core = self.modules["memory"]
        core._memory_core_ui_pretty_key = lambda key: "Favourite colour"
        core.memory_core_value_to_text = lambda value, **kwargs: value
        core._memory_core_doc_discovery = lambda: {"fact_count": 1, "episode_count": 1, "open_loop_count": 1,
            "users": [{"user_name": "Kim", "doc": {"facts": {"colour": {"value": "Blue", "updated_at": 123}},
                       "retired_facts": [{"value": "private-old"}]},
                       "episodes": [{"summary": "Plan the picnic", "status": "open", "occurred_at": 124}]}]}
        self.store.hashes["mem:stats:memory_core"] = {"run_count": "3", "updated_facts": "0"}
        result = await app._dashboard_payload(refresh_briefs=True)
        row = next(s for s in result["sections"] if s["id"] == "memory")
        self.assertIn("Plan the picnic", row["summary"])
        self.assertIn("Blue", row["items"][1]["title"])
        self.assertNotIn("private-old", json.dumps(row))

    def test_daily_roundup_includes_every_reporting_feed_and_rolls_over(self):
        urls = [f"news-{i}" for i in range(12)]
        self.modules["rss"].get_all_feeds = lambda s: {url: {"enabled": True} for url in urls}
        self.store.hashes["rss:runtime"]["dashboard_headlines"] = json.dumps([
            {"feed": hashlib.sha256(url.encode()).hexdigest(), "source": url, "title": f"Story {i}",
             "published": time.time()} for url in urls for i in range(5)])
        def roundup():
            return next(c for c in app._dashboard_brief_contexts(app._dashboard_build_snapshot()) if c["id"] == "rss")
        ctx = roundup()
        self.assertEqual(len(ctx["data"]["feeds"]), 12)
        self.assertIn("60 stories today", ctx["data"]["summary"])
        with patch.object(cores.time, "time", return_value=time.time() + 90000):
            self.assertTrue(roundup()["direct"])
