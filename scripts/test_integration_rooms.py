from __future__ import annotations

import unittest
from unittest.mock import patch

from tater.extensions import integrations


class FakeRedis:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value

    def incr(self, key):
        value = int(self.values.get(key, 0)) + 1
        self.values[key] = str(value)
        return value


class RemoveIntegrationRoomTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.speakers = [
            {"id": "kitchen", "name": "Kitchen speaker", "room": "Kitchen", "capabilities": ["media"]},
            {"id": "office", "name": "Office speaker", "room": "Office", "capabilities": ["media"]},
        ]
        snapshot = {"groups": [{"id": "sonos", "name": "Sonos", "devices": self.speakers}], "errors": []}
        self.enterContext(patch.object(integrations, "_load_integration_devices_live", return_value=snapshot))
        self.enterContext(patch.object(integrations, "_enabled_integration_ids", return_value=["sonos"]))
        self.refresh()

    def refresh(self):
        return integrations.refresh_integration_device_registry_cache(self.redis)

    def test_remove_empty_custom_room(self):
        integrations.create_integration_room("Workshop", self.redis)
        result = integrations.remove_integration_room("workshop", self.redis)

        self.assertNotIn("workshop", {room["id"] for room in result["registry"]["rooms"]})
        self.assertEqual(result["registry"]["total"], 2)
        self.assertEqual(result["room_overrides"]["rooms"], [])
        self.assertTrue(integrations.remove_integration_room("workshop", self.redis)["ok"])

    def test_remove_discovered_room_keeps_devices_unassigned_after_refresh_and_recreation(self):
        integrations.rename_integration_device("sonos", "kitchen", "Kitchen Audio", self.redis)
        result = integrations.remove_integration_room("kitchen", self.redis)

        devices = {device["id"]: device for device in result["registry"]["devices"]}
        self.assertEqual(devices["kitchen"]["room_id"], "unassigned")
        self.assertEqual(devices["kitchen"]["room"], "Unassigned")
        self.assertEqual(devices["kitchen"]["name"], "Kitchen Audio")
        self.assertEqual(devices["office"]["room_id"], "office")

        self.speakers.append({"id": "returning", "name": "Other kitchen speaker", "room": "Kitchen"})
        self.assertNotIn("kitchen", {room["id"] for room in self.refresh()["rooms"]})
        integrations.create_integration_room("Kitchen", self.redis)
        devices = {device["id"]: device for device in self.refresh()["devices"]}
        self.assertEqual(devices["kitchen"]["room_id"], "unassigned")
        self.assertEqual(devices["returning"]["room_id"], "kitchen")

    def test_remove_renamed_room_moves_direct_and_aliased_assignments_and_clears_playback(self):
        integrations.rename_integration_room("kitchen", "Dining room", self.redis)
        integrations.assign_integration_device_room("sonos", "offline", room_id="dining_room", client=self.redis)
        integrations.set_integration_room_preferred_media_player("dining_room", "sonos:kitchen", self.redis)
        integrations.set_integration_room_preferred_media_player("office", "sonos:office", self.redis)

        result = integrations.remove_integration_room("dining_room", self.redis)
        overrides = result["room_overrides"]
        self.assertEqual(overrides["room_aliases"]["kitchen"], "unassigned")
        self.assertEqual(overrides["device_rooms"]["sonos::offline"], "unassigned")
        self.assertNotIn("dining_room", overrides["room_media_players"])
        self.assertEqual(overrides["room_media_players"]["office"]["target"], "sonos:office")
        self.assertEqual(integrations.get_integration_room_preferred_media_player("kitchen", self.redis), {})
        self.assertNotIn("dining_room", {room["id"] for room in result["registry"]["rooms"]})
        with self.assertRaisesRegex(ValueError, "Room not found"):
            integrations.assign_integration_device_room("sonos", "kitchen", room_id="dining_room", client=self.redis)

    def test_remove_rejects_unassigned_and_unknown_rooms(self):
        for room_id, message in (("unassigned", "Choose a named room"), ("missing", "Room not found")):
            with self.subTest(room=room_id), self.assertRaisesRegex(ValueError, message):
                integrations.remove_integration_room(room_id, self.redis)
        self.assertEqual(integrations.get_integration_room_overrides(self.redis)["room_aliases"], {})


if __name__ == "__main__":
    unittest.main()
