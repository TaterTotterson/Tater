"""Linux media backend selection without GPU requirements or network traffic."""

import os
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.install_amd_devices import selected_devices
from tater.images import engine, linux
from tater.images.catalog import MODELS, RUNTIMES
from tater.video.catalog import MODELS as VIDEO_MODELS


class LinuxMediaTests(unittest.TestCase):
    def setUp(self):
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        self.binary = Path(temporary) / "sd-cli"
        self.binary.touch(mode=0o700)
        self.enterContext(patch.object(engine.platform, "system", return_value="Linux"))
        self.enterContext(patch.object(engine.platform, "machine", return_value="x86_64"))
        self.enterContext(patch.object(os, "confstr", return_value="glibc 2.41"))
        self.enterContext(patch.dict(os.environ, {"TATER_MEDIA_BACKEND": "vulkan"}, clear=True))
        self.enterContext(patch.object(engine, "_device", None))
        self.enterContext(patch.object(engine, "root", return_value=Path(temporary)))
        self.install = self.enterContext(patch.object(engine, "install_engine", return_value=self.binary))
        self.run = self.enterContext(patch.object(linux.subprocess, "run"))
        engine._preferred_backend.cache_clear()
        self.addCleanup(engine._preferred_backend.cache_clear)

    def test_amd_probe_uses_device_row_not_driver_messages_or_cpu_name(self):
        os.environ["TATER_SETUP_PROFILE"] = "rocm"
        self.run.return_value = subprocess.CompletedProcess([], 0,
            "CPU\tAMD RYZEN AI MAX+ 395 w/ Radeon 8060S\nVulkan0\tIntel Graphics\n"
            "Vulkan1\tRadeon 8060S Graphics (RADV STRIX_HALO)\n", "ggml_vulkan: found devices")
        self.assertNotEqual(engine.backend_label(), "Vulkan")
        for _ in range(2):
            engine._prepare_engine(threading.Event())
        self.run.assert_called_once()
        self.assertEqual(engine.backend_label(), "Vulkan")
        self.assertEqual(engine.executable(), self.binary)
        model = VIDEO_MODELS["fastwan-2.2-5b"]
        with patch.object(linux, "free_vram", side_effect=[42 * 1024**3, 0]):
            large = engine.render_options(model)
            small = engine.render_options(model)
        self.assertEqual(large[:2], ["--backend", "Vulkan1"])
        self.assertNotIn("--offload-to-cpu", large)
        self.assertIn("512x512", large)
        self.assertIn("--offload-to-cpu", small)
        self.assertIn("256x256", small)
        self.assertIn("256x256", model.options)

    def test_vulkan_loader_with_no_gpu_uses_cpu_archive_and_label(self):
        self.run.return_value = subprocess.CompletedProcess([], 0,
            "Vulkan0\tllvmpipe (LLVM 19)\nCPU\tAMD RYZEN AI MAX+ 395 w/ Radeon 8060S\n", "")
        engine._prepare_engine(threading.Event())
        self.assertEqual(engine.backend_label(), "CPU")
        self.assertEqual([call.args[0] for call in self.install.call_args_list], [RUNTIMES["vulkan"], RUNTIMES["cpu"]])
        self.assertNotIn("--backend", engine.render_options(MODELS["z-image-turbo"]))

    def test_cuda_renderer_is_bundled_and_preserves_device_visibility(self):
        os.environ.update(TATER_MEDIA_BACKEND="cuda", TATER_SD_CUDA_BIN=str(self.binary),
                          CUDA_VISIBLE_DEVICES="2", UNRELATED_SECRET="private")
        self.run.return_value = subprocess.CompletedProcess([], 0, "CUDA0\tNVIDIA GPU\nCPU\tProcessor", "")
        engine._prepare_engine(threading.Event())
        self.install.assert_not_called()
        self.assertEqual(engine.backend_label(), "NVIDIA CUDA")
        self.assertEqual(engine.executable(), self.binary.resolve())
        self.assertEqual(self.run.call_args.kwargs["env"]["CUDA_VISIBLE_DEVICES"], "2")
        self.assertNotIn("UNRELATED_SECRET", self.run.call_args.kwargs["env"])
        self.run.return_value.stdout = "8000\n24000\n"
        args = engine.render_options(MODELS["z-image-turbo"])
        self.assertEqual(args[:2], ["--backend", "CUDA0"])
        self.assertIn("--offload-to-cpu", args)

    def test_failed_cuda_driver_probe_falls_back_to_cpu(self):
        os.environ.update(TATER_MEDIA_BACKEND="cuda", TATER_SD_CUDA_BIN=str(self.binary))
        self.run.side_effect = subprocess.TimeoutExpired("sd-cli", 20)
        engine._prepare_engine(threading.Event())
        self.assertEqual(engine.backend(), "cpu")
        self.assertEqual(self.install.call_args.args[0], RUNTIMES["cpu"])

    def test_explicit_cpu_does_not_probe_a_gpu(self):
        os.environ.update(TATER_MEDIA_BACKEND="cpu", TATER_SD_CUDA_BIN=str(self.binary))
        engine._prepare_engine(threading.Event())
        self.run.assert_not_called()
        self.assertEqual(engine.backend_label(), "CPU")

    def test_linux_cuda_build_matches_pinned_media_archives(self):
        source = Path(__file__).with_name("build_sd_cuda.sh").read_text()
        revision = source.split("\nrevision=", 1)[1].splitlines()[0]
        self.assertEqual(len(revision), 40)
        for asset in RUNTIMES.values():
            self.assertIn(revision[:7], asset.url)


class AmdImageTests(unittest.TestCase):
    def test_supported_amd_devices_are_installed_once_across_layers(self):
        extras = ["device-all", "optree", "device-gfx90a", "device-gfx1031", "device-gfx1151", "device-gfx1200"]
        families = ["gfx9", "gfx10", "gfx11", "gfx12"]
        self.assertCountEqual([item for group in families for item in selected_devices(extras, "all", group)], extras[2:])
        self.assertEqual([item for group in families for item in selected_devices(extras, "gfx1151", group)], ["device-gfx1151"])
        with self.assertRaises(ValueError):
            selected_devices(extras, "unknown", "gfx11")
        with self.assertRaises(ValueError):
            selected_devices(extras + ["device-gfx1300"], "all", "gfx11")

    def test_amd_and_nvidia_images_keep_separate_gpu_contracts(self):
        root = Path(__file__).resolve().parents[1]
        amd = (root / "Dockerfile").read_text()
        self.assertIn("TATER_LLAMA_CPP_GPU_BACKEND=vulkan", amd)
        self.assertIn("TATER_SPEECH_ACCELERATION=rocm", amd)
        self.assertIn("TATER_MEDIA_BACKEND=vulkan", amd)
        self.assertIn("mesa-vulkan-drivers", amd)
        self.assertIn('-DGGML_VULKAN="$vulkan"', amd)
        override = (root / "docker-compose.amd.yml").read_text()
        for device in ("/dev/kfd", "/dev/dri"):
            self.assertIn(f"{device}:{device}", override)
        self.assertNotIn("privileged:", override)
        nvidia = (root / "Dockerfile.nvidia").read_text()
        self.assertIn("TATER_LLAMA_CPP_GPU_BACKEND=cuda", nvidia)
        self.assertIn("TATER_MEDIA_BACKEND=cuda", nvidia)
        self.assertIn("COPY scripts/build_sd_cuda.sh", nvidia)


if __name__ == "__main__":
    unittest.main()
