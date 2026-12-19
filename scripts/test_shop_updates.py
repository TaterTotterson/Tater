"""Update summaries must reuse the catalog load and stay independent of AI work."""

import json
import unittest
from unittest.mock import AsyncMock, patch

from tater.web import application as app


class ShopUpdatesTests(unittest.IsolatedAsyncioTestCase):
    async def test_sidebar_uses_only_cached_updates(self):
        updates = {"groups": [{"kind": "cores", "count": 1}], "total": 1}
        with (
            patch.object(app, "_dashboard_payload", new_callable=AsyncMock) as dashboard,
            patch.object(app, "_dashboard_load_snapshot_cache") as cached,
            patch.object(app, "_dashboard_updates_snapshot") as load,
        ):
            cached.return_value = ({"updates": updates, "settings": {"private": 1}}, {"cached_at": 10})
            self.assertEqual(await app.dashboard(updates_only=True), {"generated_at": 10, "updates": updates})
            cached.return_value = (None, {"source": "miss"})
            self.assertEqual(await app.dashboard(updates_only=True), {"generated_at": 0, "updates": {}})
            dashboard.assert_not_awaited()
            load.assert_not_called()

    def test_one_check_per_shop_and_same_counts_as_dashboard(self):
        for name, kind in (("core", "cores"), ("portal", "portals"), ("verba", "verbas"), ("integration", "integrations")):
            entry = {"id": "sample", "installed_ver": "1.0", "store_ver": "1.1", "update_available": True}
            rows = [dict(entry, enabled=True), dict(entry, id="inactive", enabled=False)]
            count = 1 if kind == "integrations" else 2
            snapshot = {"installed": rows, "updates_available": count, "_catalog_items_raw": "private"}
            with self.subTest(kind=kind), patch.object(app, f"_{name}_shop_raw", return_value=snapshot) as load:
                response = getattr(app, f"get_{name}_shop")()
                load.assert_called_once_with()
                self.assertNotIn("private", json.dumps(response))
                group = response["update_group"]
                self.assertEqual(group["kind"], kind)
                self.assertEqual(group["count"], count)
                self.assertGreater(group["checked_at"], 0)
                self.assertEqual(group["items"][0]["latest"], "1.1")
