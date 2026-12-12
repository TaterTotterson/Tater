import ast
import os
import re
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Tuple
from unittest.mock import Mock

from tater.llm import model_inventory


ROOT = Path(__file__).resolve().parents[1]


class LlamaCppSpeculativeUiTests(unittest.TestCase):
    def test_settings_offer_all_supported_speculative_methods(self):
        component = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "LlmModels.vue").read_text(encoding="utf-8")
        settings = (ROOT / "frontend" / "src" / "settings" / "components" / "ModelsSettings.vue").read_text(encoding="utf-8")
        backend = (ROOT / 'tater/web/application.py').read_text(encoding="utf-8")

        self.assertIn("Speculative decoding", component)
        self.assertIn('value="draft-mtp"', component)
        self.assertIn('value="draft-dflash"', component)
        self.assertIn('value="draft-dspark"', component)
        self.assertIn('"hydra_llama_cpp_speculative_method"', settings)
        self.assertIn('"hydra_llama_cpp_mtp_draft_tokens"', settings)
        for alias in ('"mtp": "draft-mtp"', '"dflash": "draft-dflash"', '"dspark": "draft-dspark"'):
            self.assertIn(alias, backend)

    def test_speculative_controls_use_generic_container(self):
        component = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "LlmModels.vue").read_text(encoding="utf-8")

        self.assertIn("v-if=\"draft.hydra_llama_cpp_mtp_enabled\"", component)
        self.assertIn('v-model="draft.hydra_llama_cpp_speculative_method"', component)
        self.assertNotIn("hydra-llama-mtp-extra", component)

    def test_llm_runtime_is_provider_scoped_and_restores_context_estimator(self):
        component = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "LlmModels.vue").read_text(encoding="utf-8")
        models = (ROOT / "frontend" / "src" / "settings" / "components" / "ModelsSettings.vue").read_text(encoding="utf-8")
        app_js = (ROOT / "tateros_static" / "app.js").read_text(encoding="utf-8")
        styles = (ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        self.assertIn('setProvider(row, ($event.target as HTMLSelectElement).value)', component)
        self.assertIn('<section v-if="usesLlamaCpp" class="tm-form-card tm-llm-runtime-card">', component)
        self.assertIn('<section v-if="usesLlamaCpp" class="tm-form-card tm-llm-speculative"', component)
        self.assertIn('v-if="runtimeProvider === \'llama_cpp\'"', component)
        self.assertIn("Context estimator", component)
        self.assertIn("refreshContextEstimate", component)
        self.assertIn("context-estimate-endpoint", models)
        self.assertIn('modelsContextEstimate: withBasePath("/api/runtime/context-estimate")', app_js)
        self.assertIn(".tm-llm-context-card", styles)

    def test_download_companions_pick_one_per_method_for_the_selected_base(self):
        source = ROOT / "tater/web/application.py"
        names = {
            "_hf_browser_draft_candidates", "_hf_browser_matching_drafts", "_hf_browser_preferred_gguf",
            "_hf_browser_object_value", "_hf_browser_file_rows", "_hf_browser_size", "_hf_browser_file_quant",
            "_local_llm_speculative_profile", "_normalize_local_llm_speculative_method",
        }
        tree = ast.parse(source.read_text(encoding="utf-8"))
        module = ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[])
        scope = {
            "Any": Any, "Dict": Dict, "List": List, "Tuple": Tuple, "Path": Path,
            "re": re, "os": os, "logger": Mock(), "model_inventory": model_inventory,
        }
        exec(compile(module, str(source), "exec"), scope)
        base = "gemma-4-26B-A4B-it-UD-Q4_K_M.gguf"
        mtp = "gemma-4-26B-A4B-it-MTP-Q4_K_M.gguf"
        dflash = "gemma-4-26B-A4B-it-DFlash-Q8_0.gguf"
        dspark = "gemma-4-26B-A4B-it-DSpark-Q8_0.gguf"
        wrong = "gemma-4-31B-it-DSpark-Q8_0.gguf"
        split = "gemma-4-26B-A4B-it-DSpark-Q4_K_M-00001-of-00002.gguf"
        repo = "sample/base-GGUF"
        api = Mock()
        api.list_models.side_effect = [
            [SimpleNamespace(id="sample/drafts-GGUF", siblings=[SimpleNamespace(rfilename=name) for name in (dflash, dspark, wrong, split)])],
            [],
        ]
        info = SimpleNamespace(tags=["base_model:quantized:sample/base"], siblings=[])
        files = scope["_hf_browser_file_rows"](info, [base, mtp, mtp.replace("Q4_K_M", "Q8_0"), "mmproj-F16.gguf"])
        self.assertEqual(scope["_hf_browser_preferred_gguf"](files), base)
        drafts = scope["_hf_browser_draft_candidates"](api, repo, info, files)
        results = scope["_hf_browser_matching_drafts"](repo, base, drafts)
        self.assertEqual([row["filename"] for row in results], [mtp, dflash, dspark])
        self.assertEqual([row["repo_id"] for row in results], [repo, "sample/drafts-GGUF", "sample/drafts-GGUF"])
        self.assertEqual(scope["_hf_browser_matching_drafts"](repo, mtp, drafts), [])
        self.assertEqual(scope["_hf_browser_matching_drafts"](repo, "different-1B-Q4_K_M.gguf", drafts), [])

    def test_llm_boolean_controls_have_visible_state_rows(self):
        component = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "LlmModels.vue").read_text(encoding="utf-8")
        styles = (ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        for label in ("Flash attention", "GPU KV offload"):
            self.assertIn(label, component)
        self.assertIn('class="tm-llm-switch"', component)
        self.assertIn('class="tm-llm-feature-toggle"', component)
        self.assertIn(".tm-llm-switch > input", styles)
        self.assertIn(".tm-llm-feature-toggle > span", styles)

    def test_local_inventory_classifies_speculative_sidecars(self):
        source = (ROOT / 'tater/web/application.py').read_text(encoding="utf-8")
        tree = ast.parse(source)
        wanted = {"_normalize_local_llm_speculative_method", "_local_llm_speculative_profile"}
        module = ast.Module(
            body=[node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in wanted],
            type_ignores=[],
        )
        namespace = {"Any": Any, "Dict": Dict, "Path": Path, "re": re}
        exec(compile(module, str(ROOT / 'tater/web/application.py'), "exec"), namespace)
        classify = namespace["_local_llm_speculative_profile"]

        base = classify({"filename": "gemma-4-26B-A4B-it-UD-Q4_K_M.gguf"})
        mtp = classify({"filename": "gemma-4-26B-A4B-it-MTP-Q8_0.gguf"})
        dflash = classify({"filename": "gemma-4-26B-A4B-it-DFlash-Q8_0.gguf"})
        dspark = classify({"filename": "gemma-4-26B-A4B-it-DSpark-Q8_0.gguf"})
        metadata = classify({"filename": "opaque.gguf", "draft_method": "d-flash"})

        self.assertFalse(base["is_speculative_draft"])
        self.assertEqual(mtp["speculative_method"], "draft-mtp")
        self.assertEqual(dflash["speculative_method"], "draft-dflash")
        self.assertEqual(dspark["speculative_method"], "draft-dspark")
        self.assertEqual(metadata["speculative_detection_source"], "metadata")

    def test_model_pickers_separate_base_and_matching_draft_models(self):
        component = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "LlmModels.vue").read_text(encoding="utf-8")
        media = (ROOT / "frontend" / "src" / "settings" / "components" / "models" / "MediaModelCard.vue").read_text(encoding="utf-8")
        styles = (ROOT / "frontend" / "src" / "tater-ui.css").read_text(encoding="utf-8")

        self.assertIn("function isSpeculativeDraft", component)
        self.assertIn("function speculativeMethodForModel", component)
        self.assertIn("function draftMatchesBase", component)
        self.assertIn("candidate.draft_family === base.draft_family", component)
        self.assertIn("rows.filter((model) => !isSpeculativeDraft(model) && !isDecisionModel(model))", component)
        self.assertIn("speculativeMethodForModel(model) === method", component)
        self.assertIn("No compatible {{ activeSpeculative.label }} sidecar", component)
        self.assertIn("row.is_speculative_draft === true", media)
        self.assertIn(".tm-llm-draft-match.good", styles)

    def test_installed_picker_recovers_drafts_from_partial_cached_revisions(self):
        source = ROOT / "tater/web/application.py"
        targets = {"_local_llm_provider_cache_rows", "_local_llm_speculative_profile", "_normalize_local_llm_speculative_method",
                   "_mobile_installed_models"}
        tree = ast.parse(source.read_text(encoding="utf-8"))
        module = ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in targets], type_ignores=[])
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            repo = root / "models--sample--Gemma"
            main = repo / "snapshots" / "main-revision"
            earlier = repo / "snapshots" / "alternate-revision"
            main.mkdir(parents=True)
            earlier.mkdir()
            (repo / "refs").mkdir()
            (repo / "refs" / "main").write_text(main.name, encoding="utf-8")
            base_name = "gemma-4-26B-A4B-it-UD-Q4_K_M.gguf"
            dflash_name = "gemma-4-26B-A4B-it-DFlash-Q8_0.gguf"
            mtp_name = "gemma-4-26B-A4B-it-MTP-Q8_0.gguf"
            for path in (main / base_name, earlier / base_name, earlier / mtp_name, main / dflash_name, earlier / "mmproj-F16.gguf"):
                path.touch()
            (earlier / "gemma-4-26B-A4B-it-DSpark-Q8_0.gguf").symlink_to(earlier / "missing-blob")
            os.utime(main, (1, 1))
            os.utime(earlier, (2, 2))
            namespace = {
                "Any": Any, "Dict": Dict, "List": List, "Path": Path, "re": re, "time": time,
                "HYDRA_LLM_PROVIDER_LLAMA_CPP": "llama_cpp", "model_inventory": model_inventory,
                "_normalize_hydra_llm_provider": str, "_hydra_llm_provider_label": str, "_local_llm_model_root": lambda _: root,
                "_local_llm_mmproj_for_gguf": lambda _: None, "_local_llm_detect_max_context": lambda *args, **kwargs: (0, ""),
                "_local_llm_metadata_from_gguf": lambda _: (0, False, False),
            }
            exec(compile(module, str(source), "exec"), namespace)
            desktop_rows = namespace["_local_llm_provider_cache_rows"]("llama_cpp")
            for row in desktop_rows:
                row.update(namespace["_local_llm_speculative_profile"](row))
            self.assertNotIn(dflash_name, {row["filename"] for row in desktop_rows})
            namespace["_local_llm_models_payload"] = lambda **_: {"models": [
                *desktop_rows, {"model": f"sample/Gemma::{dflash_name}", "filename": dflash_name,
                                "model_path": str(root / "former-drive" / dflash_name)},
            ]}
            rows = namespace["_mobile_installed_models"]()
            self.assertEqual({row["filename"] for row in rows}, {base_name, dflash_name, mtp_name})
            self.assertEqual(len(rows), 3)
            base = next(row for row in rows if row["filename"] == base_name)
            self.assertEqual({row["filename"] for row in model_inventory.matching_drafts(base, rows)}, {dflash_name, mtp_name})


if __name__ == "__main__":
    unittest.main()
