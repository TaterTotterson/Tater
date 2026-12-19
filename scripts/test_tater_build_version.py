#!/usr/bin/env python3
from __future__ import annotations

import pathlib
import plistlib
import shutil
import subprocess
import sys
import tempfile
import unittest


REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


class TaterBuildVersionTests(unittest.TestCase):
    def test_llama_cpp_builds_follow_upstream_master_by_default(self) -> None:
        shell_sources = (
            REPO_ROOT / "setup_tater.sh",
            REPO_ROOT / "macos" / "Tater" / "scripts" / "build_app.sh",
        )

        for source_path in shell_sources:
            with self.subTest(source=str(source_path.relative_to(REPO_ROOT))):
                source = source_path.read_text(encoding="utf-8")
                self.assertIn(
                    'LLAMA_CPP_REF="${TATER_LLAMA_CPP_REF:-master}"',
                    source,
                )
                self.assertNotIn('--branch "${LLAMA_CPP_REF}"', source)
                self.assertIn('fetch --depth 1 origin "${LLAMA_CPP_REF}"', source)
                self.assertIn('checkout --detach FETCH_HEAD', source)

        docker_sources = (REPO_ROOT / "Dockerfile", REPO_ROOT / "Dockerfile.nvidia")
        for source_path in docker_sources:
            with self.subTest(source=str(source_path.relative_to(REPO_ROOT))):
                source = source_path.read_text(encoding="utf-8")
                self.assertIn("ARG LLAMA_CPP_REF=master", source)
                self.assertNotIn('--branch "${LLAMA_CPP_REF}"', source)
                self.assertIn('fetch --depth 1 origin "${LLAMA_CPP_REF}"', source)
                self.assertIn('checkout --detach FETCH_HEAD', source)

    def test_macos_app_declares_local_network_usage(self) -> None:
        info_plist = REPO_ROOT / "macos" / "Tater" / "Resources" / "Info.plist"
        with info_plist.open("rb") as handle:
            info = plistlib.load(handle)

        self.assertEqual(
            info["NSLocalNetworkUsageDescription"],
            "Tater uses your local network to find and communicate with speakers, "
            "satellites, smart-home devices, and other Tater services.",
        )
        self.assertEqual(
            info["NSBonjourServices"],
            ["_airplay._tcp", "_googlecast._tcp", "_raop._tcp"],
        )

    def test_source_version_comes_from_release_info_plist(self) -> None:
        from tater_version import resolve_tater_version

        info_plist = REPO_ROOT / "macos" / "Tater" / "Resources" / "Info.plist"
        with info_plist.open("rb") as handle:
            expected = str(plistlib.load(handle)["CFBundleShortVersionString"])

        self.assertEqual(resolve_tater_version(environment={}), expected)

    def test_packaged_app_discovers_bundle_info_plist(self) -> None:
        from tater_version import resolve_tater_version

        with tempfile.TemporaryDirectory() as tmp:
            app_contents = pathlib.Path(tmp) / "Tater.app" / "Contents"
            source = app_contents / "Resources" / "TaterSource"
            source.mkdir(parents=True)
            with (app_contents / "Info.plist").open("wb") as handle:
                plistlib.dump({"CFBundleShortVersionString": "123.4"}, handle)

            for entry in ("tater_version.py", "tater/runtime/version.py"):
                with self.subTest(entry=entry):
                    self.assertEqual(
                        resolve_tater_version(module_file=source / entry, environment={}),
                        "123.4",
                    )

    def test_environment_override_accepts_a_tag_style_version(self) -> None:
        from tater_version import resolve_tater_version

        self.assertEqual(
            resolve_tater_version(environment={"TATER_APP_VERSION": "v321.7"}),
            "321.7",
        )

    def test_docker_images_keep_the_canonical_release_info_plist(self) -> None:
        dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
        self.assertIn("!macos/Tater/", dockerignore)
        self.assertIn("!macos/Tater/Resources/", dockerignore)
        self.assertIn("!macos/Tater/Resources/Info.plist", dockerignore)

        for dockerfile_name in ("Dockerfile", "Dockerfile.nvidia"):
            dockerfile = (REPO_ROOT / dockerfile_name).read_text(encoding="utf-8")
            self.assertIn("COPY . .", dockerfile)

    def test_docker_latest_tag_is_reserved_for_the_cpu_image(self) -> None:
        workflow = (REPO_ROOT / ".github" / "workflows" / "docker-publish.yml").read_text(
            encoding="utf-8"
        )
        cpu_job, gpu_job = workflow.split("\n  gpu:\n", maxsplit=1)

        self.assertEqual(workflow.count("latest=false"), 2)
        self.assertIn("type=raw,value=latest", cpu_job)
        self.assertNotIn("type=raw,value=latest", gpu_job)
        self.assertIn('["amd","nvidia"]', gpu_job)
        self.assertIn("type=raw,value=${{ matrix.gpu }}", gpu_job)
        self.assertIn("type=ref,event=tag,suffix=-${{ matrix.gpu }}", gpu_job)
        self.assertIn("matrix.gpu == 'amd' && 'TATER_ACCELERATOR=amd'", gpu_job)
        self.assertIn("matrix.gpu == 'amd' && 'Dockerfile' || 'Dockerfile.nvidia'", gpu_job)

    def test_docker_publish_can_pin_llama_cpp_for_recovery_builds(self) -> None:
        workflow = (REPO_ROOT / ".github" / "workflows" / "docker-publish.yml").read_text(
            encoding="utf-8"
        )

        self.assertIn("llama_cpp_ref:", workflow)
        self.assertEqual(
            workflow.count("LLAMA_CPP_REF=${{ inputs.llama_cpp_ref || 'master' }}"),
            2,
        )

    def test_auth_bootstrap_and_sidebar_display_are_wired(self) -> None:
        backend = (REPO_ROOT / 'tater/web/application.py').read_text(encoding="utf-8")
        app_js = (REPO_ROOT / "tateros_static" / "app.js").read_text(encoding="utf-8")
        shell = (REPO_ROOT / "frontend" / "src" / "shell" / "AppShell.vue").read_text(encoding="utf-8")
        styles = (REPO_ROOT / "frontend" / "src" / "base.css").read_text(encoding="utf-8")

        self.assertIn('"app_version": version', backend)
        self.assertIn('id="tater-build-version"', shell)
        self.assertIn("_renderTaterBuildVersion(appVersion, appVersionLabel)", app_js)
        self.assertIn(".sidebar-build-version {\n  margin-top: auto;", styles)

    def test_sidebar_branding_is_text_only(self) -> None:
        shell = (REPO_ROOT / "frontend" / "src" / "shell" / "AppShell.vue").read_text(encoding="utf-8")

        self.assertIn('class="workspace-brand"', shell)
        self.assertIn('id="brand-name">{{ branding.firstName }}', shell)
        self.assertNotIn("/static/assets/tater-app-sidebar-icon.png", shell)

    def test_app_javascript_parses(self) -> None:
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable.")
        result = subprocess.run(
            [node, "--check", str(REPO_ROOT / "tateros_static" / "app.js")],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
