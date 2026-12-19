"""Exercise the public model install path without contacting the Hub or a live app."""
import asyncio
import hashlib
import io
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import AsyncMock, Mock, patch

from tater.llm.decision import bundle, download, encoder, router

PUBLISHED = Path(__file__).resolve().parents[1] / ".runtime/hydra-router-lab/next/hf-v1"


class BuiltinRouterTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())) / bundle.MODEL_ID
        self.enterContext(patch.object(bundle, "directory", return_value=self.root))
        self.network = self.enterContext(patch.object(download.requests, "get"))
        self.network.side_effect = AssertionError("unexpected network request")
        self.enterContext(patch.object(encoder, "available_accelerator", return_value=None))
        self.settings = {}
        self.store = Mock()
        self.store.get.side_effect = self.settings.get
        self.store.set.side_effect = self.settings.__setitem__
        bundle.unload()
        self.addCleanup(bundle.unload)

    def test_off_survives_restart_skips_download_and_never_routes(self):
        self.assertTrue(bundle.enabled(self.store))
        self.assertFalse(bundle.configure(self.store, False)["enabled"])
        bundle.unload()
        with patch.object(bundle, "start") as start:
            status = bundle.configure(self.store)
            self.assertEqual(status["phase"], "disabled")
            self.assertFalse(status["enabled"])
            with self.assertRaisesRegex(RuntimeError, "full planning"):
                asyncio.run(bundle.route(current_user_text="hey"))
            start.assert_not_called()
            self.network.assert_not_called()

    def test_unavailable_preferences_never_start_a_download_or_claim_to_save(self):
        self.store.get.side_effect = ConnectionError()
        self.store.set.side_effect = ConnectionError()
        with patch.object(bundle, "start") as start:
            self.assertEqual(bundle.configure(self.store)["phase"], "error")
            with self.assertRaises(ConnectionError):
                bundle.configure(self.store, True)
            self.assertFalse(bundle.status()["enabled"])
            start.assert_not_called()

    def test_switch_off_during_download_discards_stale_progress(self):
        started, finish = threading.Event(), threading.Event()
        def download_in_progress(root, verify, progress, cancel):
            started.set()
            finish.wait(5)
            progress(33, 100)
        with patch.object(bundle, "install", side_effect=download_in_progress):
            bundle.configure(self.store)
            worker = bundle._worker
            try:
                self.assertTrue(started.wait(2))
                self.assertEqual(bundle.configure(self.store, False)["phase"], "disabled")
            finally:
                finish.set()
                worker.join(5)
            self.assertFalse(worker.is_alive())
            self.assertEqual(bundle.status()["phase"], "disabled")
            self.assertIsNone(bundle._loaded)
            self.assertFalse(self.root.exists())

    def test_switch_off_during_load_cannot_reactivate_the_old_worker(self):
        started, finish = threading.Event(), threading.Event()
        def slow(*args, **kwargs):
            started.set()
            finish.wait(5)
            return object(), "CPU"
        with patch.object(bundle, "_choose_router", side_effect=slow), \
                patch.object(bundle, "_fingerprint", return_value=1), patch.object(bundle, "verify"):
            bundle.configure(self.store)
            worker = bundle._worker
            try:
                self.assertTrue(started.wait(2))
                bundle.configure(self.store, False)
            finally:
                finish.set()
                worker.join(5)
            self.assertFalse(worker.is_alive())
            self.assertIsNone(bundle._loaded)
            self.assertEqual(bundle.status()["phase"], "disabled")

    def test_failed_install_does_not_retry_from_a_chat(self):
        with patch.object(bundle, "install", side_effect=OSError("private details")) as install:
            state = bundle.prepare()
            self.assertEqual(state["phase"], "error")
            self.assertNotIn("private details", str(state))
            with self.assertRaisesRegex(RuntimeError, "full planning"):
                asyncio.run(bundle.route(current_user_text="hello"))
            install.assert_called_once()

    def test_simultaneous_starts_share_one_download(self):
        started, finish = threading.Event(), threading.Event()
        def unavailable(*args):
            started.set()
            finish.wait(5)
            raise OSError()
        with patch.object(bundle, "install", side_effect=unavailable) as install:
            bundle.start()
            try:
                self.assertTrue(started.wait(2))
                self.assertEqual(bundle.status()["phase"], "downloading")
                bundle.start()
            finally:
                finish.set()
                bundle._worker.join(5)
            install.assert_called_once()
            self.assertEqual(bundle.status()["phase"], "error")

    def test_network_retry_discards_interrupted_bytes_and_checks_hash_and_length(self):
        def interrupted():
            yield b"old"
            raise download.requests.ConnectionError()
        self.network.side_effect = None
        reply = self.network.return_value.__enter__.return_value
        reply.iter_content.side_effect = [interrupted(), [b"new"], [b"bad"], [b"oversize"]]
        buffer = io.BytesIO()
        digest = hashlib.sha256(b"new").hexdigest()
        with patch.object(download.time, "sleep"):
            download._fetch("config.json", buffer, 3, digest)
        self.assertEqual(buffer.read(), b"new")
        self.assertEqual(self.network.call_count, 2)
        with self.assertRaisesRegex(ValueError, "hash"):
            download._fetch("config.json", buffer, 3, digest)
        with self.assertRaisesRegex(ValueError, "size"):
            download._fetch("config.json", buffer, 3, digest)

    def test_gpu_faster_and_cpu_recovery_on_later_failure(self):
        provider = "CUDAExecutionProvider"
        encoder.available_accelerator.return_value = provider
        gpu = Mock(route=AsyncMock(side_effect=RuntimeError("unsupported shape")))
        for model in (gpu.primary, gpu.reviewer):
            model.encoder.session.get_providers.return_value = [provider, "CPUExecutionProvider"]
        cpu = Mock(route=AsyncMock(return_value={"choice": "chat"}))
        with patch.object(router, "TaterRouter", side_effect=[gpu, cpu, cpu]), \
                patch.object(bundle, "_probe", side_effect=[0.01, 0.04]), \
                patch.object(bundle, "_fingerprint", return_value=1), patch.object(bundle, "verify"):
            self.assertEqual(bundle.prepare()["backend"], "CUDA + CPU")
            self.assertEqual(asyncio.run(bundle.route())["choice"], "chat")
            self.assertEqual(bundle.status()["backend"], "CPU")
            self.assertEqual(bundle.prepare()["phase"], "loaded")

    def test_unusable_gpu_runs_on_cpu(self):
        encoder.available_accelerator.return_value = "CUDAExecutionProvider"
        cpu = object()
        with patch.object(router, "TaterRouter", side_effect=[RuntimeError("no driver"), cpu]):
            self.assertEqual(bundle._choose_router(self.root), (cpu, "CPU"))

    @unittest.skipUnless((PUBLISHED / "tater-dual-v1.zip").exists(), "Needs local release package")
    def test_first_boot_offline_restart_and_cache_repair_with_real_package(self):
        seen = []
        def get(url, **kwargs):
            name = url.split("/")[-1]
            self.assertEqual(url, download._URL + name)
            seen.append(name)
            def chunks(size):
                with (PUBLISHED / name).open("rb") as stream:
                    while block := stream.read(size):
                        yield block
            response = Mock(iter_content=chunks)
            from contextlib import nullcontext
            return nullcontext(response)
        self.network.side_effect = get
        # Simulate an older package with the same public ID in the cache.
        # Disabled installations should not be upgraded until enabled again.
        self.root.mkdir(parents=True)
        old = self.root / "details.npz"
        old.write_bytes(b"earlier revision")
        (self.root / "user-file").write_bytes(b"keep")
        bundle.configure(self.store, False)
        bundle.configure(self.store)
        self.assertEqual(seen, [])
        self.assertEqual(old.read_bytes(), b"earlier revision")
        bundle.configure(self.store, True)
        bundle._worker.join(20)
        self.assertEqual(bundle.status()["backend"], "CPU")
        self.assertEqual(bundle.status()["version"], "v1")
        self.assertTrue(bundle.uses_examples())
        self.assertIsNotNone(bundle.load().primary.ranker)
        self.assertIsNotNone(bundle.load().primary.conversation)
        self.assertIsNotNone(bundle.load().reviewer.conversation)
        self.assertEqual((self.root / "continuations.npz").stat().st_size, bundle.FILES["continuations.npz"][0])
        self.assertEqual((self.root / "user-file").read_bytes(), b"keep")
        expected = ["config.json", "tater-dual-v1.zip"]
        self.assertEqual(seen, expected)
        bundle.configure(self.store, False)
        self.assertIsNone(bundle._loaded)
        self.assertTrue(bundle.installed())
        bundle.configure(self.store, True)
        bundle._worker.join(20)
        self.assertTrue(bundle.enabled(self.store))
        self.assertEqual(bundle.status()["phase"], "loaded")
        self.assertEqual(seen, expected)
        bundle.unload()
        for count, filename in enumerate(("details.npz", "continuations.npz"), start=2):
            with (self.root / filename).open("r+b") as stream:
                stream.write(b"damaged")
            self.assertEqual(bundle.prepare()["phase"], "loaded")
            self.assertEqual(seen, expected * count)
            bundle.unload()
        self.assertEqual((self.root / "user-file").read_bytes(), b"keep")
        bundle.verify(self.root)
