#!/usr/bin/env python3
from __future__ import annotations

import pathlib
import unittest


REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]


class VueDashboardIntegrationsTests(unittest.TestCase):
    def test_dashboard_and_integrations_are_loaded_by_the_shared_vue_shell(self) -> None:
        app_js = (REPO_ROOT / "tateros_static" / "app.js").read_text(encoding="utf-8")
        shell = (REPO_ROOT / "frontend" / "src" / "shell" / "AppShell.vue").read_text(encoding="utf-8")

        self.assertIn('import DashboardApp from "../dashboard/DashboardApp.vue"', shell)
        self.assertIn('import IntegrationsApp from "../integrations/IntegrationsApp.vue"', shell)
        self.assertIn("dashboard: DashboardApp", shell)
        self.assertIn("integrations: IntegrationsApp", shell)
        self.assertIn("createDashboardVueOptions", app_js)
        self.assertIn("createIntegrationsVueDescriptor", app_js)
        self.assertNotIn("mountVueDashboard", app_js)
        self.assertNotIn("mountVueIntegrations", app_js)

    def test_dashboard_keeps_live_controls_and_navigation(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "dashboard" / "DashboardApp.vue").read_text(encoding="utf-8")
        styles = (REPO_ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        self.assertIn("refresh_snapshot=true", source)
        self.assertIn("refreshBriefsEndpoint", source)
        self.assertIn("personal_person_id", source)
        self.assertIn("onNavigate", source)
        self.assertIn("window.setInterval", source)
        self.assertNotIn('class="td-status-grid"', source)
        self.assertNotIn("Status tiles", source)
        self.assertIn('class="tv-modal td-dashboard-controls"', source)
        self.assertEqual(source.count('class="tv-checkbox" type="checkbox"'), 2)
        self.assertIn(".td-dashboard-controls .tv-toggle .tv-checkbox { width: 15px !important;", styles)
        self.assertIn(".td-dashboard-controls .tv-toggle > span { min-width: 0; flex: 1; }", styles)

    def test_environment_artwork_is_full_width_and_uncropped(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "dashboard" / "DashboardApp.vue").read_text(encoding="utf-8")
        styles = (REPO_ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        self.assertIn(".td-section { display: grid; align-content: start; height: auto;", styles)
        self.assertIn("const sortedSections = computed(() =>", source)
        self.assertIn('v-for="section in sortedSections"', source)
        self.assertIn('role="tablist" aria-label="Dashboard sections"', source)
        self.assertIn('role="tabpanel"', source)
        self.assertIn('sectionItems(selectedSection.value)', source)
        self.assertIn('v-for="(item, index) in selectedItems"', source)
        self.assertIn('showMedia && itemImage(item)', source)
        self.assertIn('showMetrics && selectedSection.stats?.length', source)
        self.assertIn(".td-section.section-environment .td-items { grid-template-columns: minmax(0, 1fr);", styles)
        self.assertIn(".td-section.section-environment .td-item img { width: 100%; height: auto;", styles)
        self.assertIn("object-fit: contain;", styles)

    def test_integrations_surface_includes_full_management_area(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "integrations" / "IntegrationsApp.vue").read_text(encoding="utf-8")
        styles = (REPO_ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        for feature in (
            "update-all",
            "saveRepos",
            "saveIntegrationSettings",
            "refreshRegistry",
            "create_room",
            "remove_room",
            "assign_device_room",
            "rename_device",
            "set_room_preferred_media_player",
            "refreshActivity",
        ):
            self.assertIn(feature, source)
        self.assertIn('.tater-vue-surface .ti-purge input[type="checkbox"]', styles)
        self.assertIn("min-width: 13px;", styles)
        self.assertIn("white-space: nowrap;", styles)
        self.assertIn('class="ti-connection-row"', source)
        self.assertIn('class="ti-device-filters"', source)
        self.assertIn('class="ti-list ti-room-picker"', source)
        self.assertIn('class="ti-settings-page"', source)
        self.assertIn('openDeviceSettings(device, $event)', source)
        self.assertIn('v-show="!showingSettings"', source)
        self.assertIn('v-if="showingSettings"', source)
        self.assertNotIn("PopupTransition", source)
        self.assertIn("@container integrations (max-width: 590px)", styles)

    def test_integration_select_fields_render_as_dropdowns(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "integrations" / "IntegrationsApp.vue").read_text(encoding="utf-8")

        self.assertIn('v-else-if="field.type === \'select\'"', source)
        self.assertIn('v-for="option in field.options || []"', source)
        self.assertIn("optionValue(option)", source)
        self.assertIn("optionLabel(option)", source)
        self.assertNotIn("innerHTML", source)

    def test_integration_settings_support_guided_steps_and_read_only_results(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "integrations" / "IntegrationsApp.vue").read_text(encoding="utf-8")
        styles = (REPO_ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")
        registry = (REPO_ROOT / 'tater/extensions/integrations.py').read_text(encoding="utf-8")

        self.assertIn("const settingsSteps = computed", source)
        self.assertIn('class="ti-settings-steps"', source)
        self.assertIn(':readonly="Boolean(field.readonly || field.read_only)"', source)
        self.assertIn("settingsIntegration?.settings_save !== false", source)
        self.assertIn("actionDisabled(action)", source)
        self.assertIn(".ti-settings-step { display: grid;", styles)
        self.assertIn('result["settings_steps"]', registry)
        self.assertIn('result["settings_save"]', registry)

    def test_device_and_organize_tabs_use_background_registry_refresh(self) -> None:
        source = (REPO_ROOT / "frontend" / "src" / "integrations" / "IntegrationsApp.vue").read_text(encoding="utf-8")

        self.assertIn("async function loadRegistry", source)
        self.assertIn("async function waitForRegistryWarmup", source)
        self.assertIn("integration_device_registry/run", source)
        self.assertIn("Integration devices refreshed.", source)
        self.assertNotIn("refresh=true", source)
        self.assertIn('if (tab === "devices") void loadRegistry(false);', source)
        self.assertIn('if (tab === "rooms") void loadRegistry(true);', source)


if __name__ == "__main__":
    unittest.main()
