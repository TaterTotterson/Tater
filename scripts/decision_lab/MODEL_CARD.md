# Tater Dual v1

The current [model card](HUB_CARD.md) and [evaluation](RELEASE.md)
cover the updated v1 package. The figures below describe the original
revision retained for historical comparisons.

Tater Dual is Hydra's built-in local English router. Its two encoders
must agree on chat or on one specific allowed tool before planning can be skipped.
A disagreement, missing information, low confidence, or model error leaves the
turn with the planner. The regular tool invocation and permission checks still
apply. The router does not generate an answer or perform an action.

## Installation

Use a Tater build with the Tater Dual adapter. The model folder is
`$TATER_AGENT_ROOT/models/decision/tater-dual-v1/`. The default data root for a
source checkout is `agent_lab/`. Keep the folder intact. The app verifies pinned
checksums before loading the eleven inference files. Training data, training
caches, chats and tool credentials are excluded. The bundle uses 135.8 MB on
disk. RAM and the first request can cost more than the warm timings below suggest.

Tater downloads [the public package](https://huggingface.co/TaterTotterson/Tater-Dual-v1)
at startup if the files are missing or fail verification. No llama.cpp slot
is needed. **Settings → Models & intelligence → Chat models & routing → Decision Router**
shows progress and the selected runtime. **Use Tater Dual** is on by default.
Switch it off for other languages to use full planning, unload the router
and skip future downloads. Installed files stay on disk. CPU is supported on its own. When a
supported accelerator is available, Tater compares its speed with CPU on first load.

## Evidence

This is the first run on 96 English prompts written after the package was frozen.
The evaluation used a 31-tool catalog, 20 new tools, and a 67-tool Tater snapshot.
Both thresholds were evaluated on the same predictions using Hydra's real guards.

| Model | Threshold | Correct direct | Sent to planner | Raw route and tool matches | Median routing time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Tater Dual | 0.70 | 38 / 38 | 58 | 75 / 96 | 4.94 ms |
| Tater Dual | 0.90 | 13 / 13 | 83 | 75 / 96 | 4.94 ms |
| Previous pair | 0.70 | 39 / 46 | 50 | 75 / 96 | 4.59 ms |
| D3 Flash Artemis IQ3_M | 0.70 | 49 / 56 | 40 | 64 / 96 | 1,134.35 ms |
| D3 Flash Artemis IQ3_M | 0.90 | 33 / 35 | 61 | 64 / 96 | 1,134.35 ms |

The primary classifier still proposed a tool on incomplete requests. The new
checks prevented all ten deliberately incomplete plugin requests from skipping
planning. Five of the ten corresponding complete requests went straight to the
right tool. On the 0.70 comparison, the new checks prevented seven mistakes
and deferred one extra correct decision compared with the previous pair.

Earlier tests informed development. At 0.70 the package made 255 correct direct
decisions across 750 previous cases, with 495 referrals. A separate 48-request
stress test had 12 correct direct decisions and 36 referrals. All 130 cases with
the requested tool removed went to planning. On the 1,146 public MASSIVE test
utterances, 592 of 601 direct decisions matched the mapped topic. The other 545
went to planning. Public labels do not assess the completeness of tool arguments.

## Limits

- The sample is small. Even 38 correct decisions out of 38 are compatible with
  a true success rate close to 91% at the lower end of a 95% Wilson interval
  under independent sampling. Synthetic tests cannot establish real-world reliability.
- The detail classifiers infer requirements from text for quantities, identifiers,
  dates, times and message content. They cannot validate arbitrary schemas.
  Long inputs, unseen languages, unclear plugin descriptions, accents, speech
  transcription errors and ambiguous references need more testing.
- Latencies compare a local D3 server with in-process CPU inference on one Mac.
  Planning and execution were excluded. Large catalogs cost more to encode
  after a change. The 130 catalog changes took a median of 156 ms per turn.
- Tater uses 0.70 because it produced more correct shortcuts on this sample.
  The benchmark does not measure live task completion or qualify all hardware.

## Sources

The adjacent `provenance.json` pins the encoder revisions and asset digests.
Tater-trained classifiers use synthetic examples, short tool metadata and
selected English utterances from [Amazon MASSIVE](https://huggingface.co/datasets/AmazonScience/massive)
by FitzGerald et al. (2022), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
The English data was filtered, deduplicated and mapped into Tater categories.
The encoders are [BGE Base](https://huggingface.co/Xenova/bge-base-en-v1.5) and
[MiniLM](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2).
The public archive includes license notices for the distributed assets.
