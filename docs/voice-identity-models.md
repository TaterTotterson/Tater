# Voice identity models

Speaker ID uses the trained w2v-BERT 2.0 speaker-verification model, and Emotion ID uses Emotion2vec+ Base. Both run on the Tater server, or on its paired Spud Hub when that route is selected. Neither backend imports SpeechBrain.

## Speaker identification

- Repository: `zl389/w2v-bert-2.0_SV`
- Revision: `4e7b92e88f69b6a0aa5a6fdd3dfdb458ed615967`
- Checkpoint: `model_lmft_0.14.pth` (about 2.35 GB)
- Output: 256-dimensional, unit-normalized speaker embeddings
- Matching: cosine similarity against the average of a speaker's enrollment samples

This is the complete trained speaker model: its w2v-BERT encoder, layer adapters, multi-layer feature aggregation, attentive statistics pooling, and embedding head. The bare `facebook/w2v-bert-2.0` encoder is not a substitute. Tater uses stock Transformers with the published unpruned inference architecture and requires every inference parameter to load. It does not execute training YAML, download model Python, or accept partial checkpoint matches. Weight downloads are revision-pinned and SHA-256 checked.

The initial matching threshold is 0.60, with a 0.05 runner-up margin. These are starting settings, not a claimed calibration for every household. Tune with recordings from the actual satellites and include un-enrolled voices when checking false matches.

The speaker inference architecture follows [Li, Cheng and Li's implementation](https://github.com/ZXHY-82/w2v-BERT-2.0_SV), *Enhancing Speaker Verification with w2v-BERT 2.0 and Knowledge Distillation Guided Structured Pruning*. Its upstream license is CC BY-NC-SA 4.0; the full notice is retained in `tater_voice/third_party/w2v_bert2_sv_LICENSE.txt`. Checkpoint and upstream license terms still apply when distributing or using these models.

## Speaker focus experiment

In **Models → Speaker ID → Settings**, the two Speaker focus controls let you try target-speaker endpointing and extraction independently. Both default to on. Speaker Focus runs with local Speaker ID enabled, the extractor installed, and a saved Speaker Focus voiceprint. Tater uses regular listening until those are available. Capture one clear sample under Speaker ID → People to add the extractor's voiceprint to an existing profile. The capture saves the two model embeddings locally. Tater starts extraction using the saved voiceprint at the beginning of a wake-word turn, then confirms the voice on the extracted audio before using it. Ambiguous turns use the regular voice pipeline. With Best Match enabled, the selected voice must be the closest enrolled match and score at least 0.55. With several ready profiles, Automatic starts with the marked wake phrase audio when the satellite supplies it. An inconclusive wake match can be resolved by comparing extracted voices from the early command. Automatic requires a clear lead over the next match and uses the same selected voice for the whole turn. A fixed focus voice is also available in Settings. The last completed test turn shows the chosen voice and where it was matched.

With extraction enabled, Tater feeds isolated audio to streaming transcription once it confirms the speaker. It includes audio buffered from the start of the command. When the wake clip is too short or the match is inconclusive, Tater can check a portion of the wake clip together with the beginning of the command. A confirmed speaker carries over to Continued Chat on the same satellite. The follow-up uses a fresh voice check for that speaker. If the isolated command or follow-up is unclear, Tater ends the turn quietly. With target-speaker endpointing enabled, the end-of-speech timer uses sustained speech in the isolated audio. The initial wait for speech after the wake word stays the same.

The experiment uses the [Scicom CPU Voice Isolator release](https://huggingface.co/Scicom-intl/voice-isolator-cpu) at revision `b5d2c532a322c4a3a851b9fbe1db4854cf201d3d`. For local evaluation, place `agent/int8/config.json`, `agent/int8/enroll.onnx`, `agent/int8/step.onnx`, and `voice_isolator/onnx_stream.py` from that revision in `models/speaker_id/speaker-focus-research` under the Tater agent root, using their base filenames. The app verifies the four known SHA-256 hashes before loading. The research runtime and weights are provisioned separately.

## Vocal emotion

- Repository: `emotion2vec/emotion2vec_plus_base`
- Revision: `b318240bfe67db81a8c572ecb37ce9c3759b81c9`
- Runtime: pinned FunASR 1.3.1, using installed inference code
- Downloaded checkpoint: about 1.12 GB
- Input: 16 kHz mono waveform

The seven supported emotion categories are angry, disgusted, fearful, happy, neutral, sad, and surprised. The model also predicts other and unknown. Those results never become tone hints. A known category only adds a hint if it clears the configured confidence threshold (initially 0.60), and neutral hints respect the existing preference. Hints are weak cues about vocal delivery; they do not instruct Tater to announce a classification or assert how the user feels.

Emotion2vec+ Base is already fine-tuned for classification, rather than the unadapted emotion2vec representation model. Downloads include its exact config and label vocabulary. Model-specific terms are published with the [Emotion2vec+ release](https://huggingface.co/emotion2vec/emotion2vec_plus_base).

## Updating an existing installation

1. Run the normal Tater setup/update to install the updated requirements, then restart Tater.
2. Existing enable, prompt, route, and hardware preferences remain. The old SpeechBrain hardware setting is renamed to Identity Model Acceleration. Old model-specific thresholds reset to the new starting defaults.
3. Enroll speakers again and reconnect their voice profiles to People as needed. The new backend starts with `agent_lab/speaker_id/profiles-w2v-bert2.json`; it never interprets old ECAPA embeddings as w2v-BERT embeddings. Old conversation identities and last-result records are not reused as new-model results.
4. Enabled models download on warmup or first use. A successful replacement load retires only its known old managed SpeechBrain weight directory. Unrelated models and People records are not removed. The unused old enrollment file is not read or converted.
5. Update both ends of a SpudLink identity route. Speaker embedding metadata includes provider, model, revision, checkpoint and dimensions. A mismatched Hub produces an update-required error or uses an explicitly configured local fallback. It never silently mixes embedding spaces.

Initial downloads total about 3.5 GB plus small frontend files. Model caches stay under the configured Tater agent root. CUDA, ROCm, Apple MPS and CPU preferences use the existing hardware selector, with CPU fallback when an accelerated model load fails.
