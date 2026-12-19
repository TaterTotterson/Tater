# Local Hydra decision lab

Tater-trained classifiers use frozen, quantized
[MiniLM](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2),
[BGE Base](https://huggingface.co/Xenova/bge-base-en-v1.5) or
[BGE Large](https://huggingface.co/Xenova/bge-large-en-v1.5) text encoders on CPU.
The lab leaves Tater's model settings alone. The Python adapter loads these
checkpoints separately from the GGUF picker.

## Conversation routing

The public v1 archive includes `continuations.npz` alongside the encoders.
It contains a request classifier and a prior-action classifier for each encoder.
Fit these offline in the candidate directory before packaging. Use the lab's
scikit-learn environment and a candidate with both encoders.

```sh
work=.runtime/hydra-router-lab/next
python -m scripts.decision_lab.train_continuations "$work/candidate4" "$work/candidate4/continuations.npz"
TATER_LAB_PACKAGE="$work/hf-v1" python -m unittest scripts.decision_lab.test_shortcuts scripts.test_decision_router
```

Complete requests can stand on their own after unrelated chat. An edit can
reuse a target only when both encoders agree on the kind of change and
Hydra confirms a recent successful action in the same conversation.
The current catalog and permission checks still apply. The process keeps
digests of up to three exchanges per conversation for matching, with a
five-minute eligibility window. A restart, mismatch or missing history
leaves resolution to full planning. The executor builds a new call.

The 96 lighting cases vary six histories across 16 requests. The simulated
device test checks the actual executor prompt and supplies mock tool calls.
Neither test controls physical devices.

## Tater Dual v1 update from the fourth lab candidate

Read the [evaluation and release notes](RELEASE.md) before promoting a package.
Start from the v3 folder below. Use a new destination for each run.
The offline training environment used scikit-learn 1.9.1 for the
liblinear L1 classifiers, SciPy, NumPy and threadpoolctl. The runtime uses
the existing ONNX encoders and NumPy.

```sh
lab=.runtime/hydra-router-lab
work="$lab/next"
python -m scripts.decision_lab.train_ranking "$work/universal" "$work/candidate4" "$work/catalog.json"
python -m scripts.decision_lab.train_continuations "$work/candidate4" "$work/candidate4/continuations.npz"
python -m scripts.decision_lab.package_shortcuts "$work/candidate4" "$lab/hf-v1" "$work/hf-v1" --release-v1
python -m scripts.decision_lab.export "$work/candidate4" "$work/staged/models/decision"
TATER_LAB_PACKAGE="$work/hf-v1" python -m unittest scripts.decision_lab.test_shortcuts scripts.decision_lab.test_lab scripts.test_builtin_decision
for model in universal candidate4
do
    python -m scripts.decision_lab.evaluate --tater "$work/$model" --catalog "$work/catalog.json" --shortcut-check --output "$work/$model-check.jsonl"
    python -m scripts.decision_lab.transfer_check "$work/$model" "$work/catalog.json" "$work/$model-transfer.jsonl"
    python -m scripts.decision_lab.acceptance "$work/$model" "$work/catalog.json" "$work/$model-acceptance.jsonl"
    cat "$work/$model-check.jsonl" "$work/$model-transfer.jsonl" "$work/$model-acceptance.jsonl" > "$work/$model-complete.jsonl"
done
python -m scripts.decision_lab.compare "$work/universal-complete.jsonl" "$work/candidate4-complete.jsonl"
```

The comparison checks the request, tools, order and threshold for each row.
Use the direct results and required deferrals for release decisions. The
`exact` column describes raw proposals, including ones that never passed
the confidence or completeness checks.

## Tater Dual v3 local candidate

The [transfer report](TRANSFER.md) compares known and unfamiliar tools.
Start with the v2 training step below. Keep both model folders separate.
The default download remains pinned to v1.

```sh
lab=.runtime/hydra-router-lab
work="$lab/next"
python -m scripts.decision_lab.train_matching "$lab" "$work/model-v2" "$work/universal" "$work/catalog.json"
python -m scripts.decision_lab.evaluate --tater "$work/universal" --catalog "$work/catalog.json" --shortcut-check --output "$work/universal.jsonl"
python -m scripts.decision_lab.transfer_check "$work/universal" "$work/catalog.json" "$work/transfer3.jsonl"
python -m scripts.decision_lab.package_shortcuts "$work/universal" "$lab/hf-v1" "$work/universal-candidate"
TATER_LAB_PACKAGE="$work/universal-candidate" python -m unittest scripts.decision_lab.test_shortcuts
```

## Tater Dual v2 local candidate

The [candidate report](SHORTCUTS.md) includes the results and limitations. The default
app download still uses the pinned v1 package. A v2 model needs the updated
`intents.py` and `details.py` runtime in this checkout. Stage all eleven files
together. Do not replace files in a v1 installation.

Start from the v1 lab and its English MASSIVE training split. Use a separate
output folder under the lab. The Shop path points to the local Shop repository.
The training environment also needs scikit-learn, SciPy and threadpoolctl.

```sh
lab=.runtime/hydra-router-lab
work="$lab/next"
mkdir -p "$work"
python -m scripts.decision_lab.tool_catalog ../Tater_Shop "$work/catalog.json"
python -m scripts.decision_lab.train_shortcuts "$lab" "$work/model-v2" "$work/catalog.json"
python -m scripts.decision_lab.evaluate --tater "$work/model-v2" --catalog "$work/catalog.json" --shortcut-check --output "$work/check.jsonl"
python -m scripts.decision_lab.package_shortcuts "$work/model-v2" "$lab/hf-v1" "$work/candidate"
python -m unittest scripts.decision_lab.test_shortcuts
```

Use a fresh packaging destination. The script includes only the model assets
and attribution files. It skips the embeddings cache. Tests exercise the candidate
through the app installer using a temporary model folder. Set `TATER_LAB_NEXT` when
using a different work folder.

The inventory reads literal Shop metadata without loading Verbas or running Cores.
Training uses the same short descriptions Hydra produces, including punctuation.
When the inventory changes, add independent examples to `tool_requests.txt` and
`shop_check.txt`. The first supplies training utterances. The second tests one
request per tool against the full inventory and again with its target removed.
Keep the earlier 67-tool lab snapshot in the lab root to reproduce comparisons.
The global inventory is an offline training fixture. Runtime routing still sees
only the tools supplied by Hydra for the current turn.

## Fourth round and local package

The [model card](MODEL_CARD.md) summarizes the frozen package, installation,
release checks and limitations. Runtime code lives in `tater/llm/decision/`.
Training and evaluation stay in this lab. At startup, Tater downloads the pinned
[Tater Dual v1 package](https://huggingface.co/TaterTotterson/Tater-Dual-v1) if
needed. The English router is on by default. Switching off **Use Tater Dual**
skips the download and uses the full planner. It runs independently of GGUFs
and ignores old router selections.

Two additional classifiers per field score whether the selected tool requires
a detail and whether the user supplied it. The ten classifiers use 11,665
synthetic tool descriptions and 13,925 synthetic requests. Their inputs are
lexical features shared across domains. Both chat heads must also support
a proposed chat shortcut. These checks can only reduce confidence.
The primary answer is kept so a vetoed mistake still appears in raw accuracy.

Start from the third-round folders below. Run the following from the project root.
The export destination must be new. It stays separate from live app data.

```sh
lab=.runtime/hydra-router-lab
python -m scripts.decision_lab.train_details "$lab/details.npz"
python -m scripts.decision_lab.export "$lab" "$lab/staged/models/decision"
python -m unittest scripts.decision_lab.test_lab scripts.test_decision_router
python -m scripts.decision_lab.evaluate --tater "$lab/staged/models/decision/tater-dual-v1" --release-check --catalog "$lab/catalog.json" --threshold 0.70 --output "$lab/release-local.jsonl"
```

Use `--threshold 0.70` for the application default. The 48 `--detail-check`
and 112 `--qualification` prompts were development checks. The 96
`--release-check` prompts stayed unseen until the model was packaged.
Treat them as regressions in future rounds. The exported model requires the
exact files listed in `tater/llm/decision/checksums.py`. Different catalogs or
training environments can change the hashes. Use `--tater "$lab"` to measure new
experimental weights before a separate review and version update. Never relax
the production checksum checks to load an experimental model.

## Third round

The latest candidate adds a 55-class intent classifier to each eight-question
router. It learns from 6,659 distinct English utterances, including 2,274 synthetic
examples after deduplication. Four-fold predictions and simulated missing classes
train a confidence estimator. A separate classifier learns when clauses require
planning from 7,051 examples. These models reuse each encoder's output.
No personal chats, device logs or D3 responses were used for training.

- The specialist recognizes a capability by a hash of its ID and the short
  description visible to Hydra. It can choose only a recognized target present
  in the current request. Changed and unfamiliar tools retain description-based
  ranking. Each checkpoint holds the hashes for the local catalog at training time.
- The optional agreement check uses BGE Base first. MiniLM reviews potential
  shortcuts. Both must independently clear Hydra's threshold and agree on the
  route and exact tool ID. The reviewer can lower confidence or send a turn
  to planning. It cannot select another tool. The primary route and eight
  answers remain visible for diagnosis. A referral does not guarantee that
  the planner will succeed.
- A routing decision does not authorize an action, validate its arguments, or
  replace any of Hydra's permission checks. Missing details for unfamiliar
  capabilities remain a risk even when both models agree.

### How to read the results

All runs used the same case and catalog hashes and the 0.70 threshold within
each comparison. **Exact** counts correct raw route and tool predictions, including
requests labeled for planning. **Direct** counts only chat and single-tool routes
that pass Hydra's guards. **Correct direct** is the fraction correct among those.
All other turns would use the planner, including some correct raw predictions.
The benchmark never runs the planner or actions. The times measure routing on
this Mac, excluding startup. D3 used its local server and the CPU routers ran
in process. End-to-end reply times cannot be inferred from these numbers.

**Final 80 requests, after freezing the models and agreement rule**

| Router | Exact | Correct direct | Planner | Median |
| --- | ---: | ---: | ---: | ---: |
| D3 Flash Artemis IQ3_M | 61 / 80 | 46 / 49 | 31 | 1,147.78 ms |
| MiniLM, 24 MB | 56 / 80 | 22 / 26 | 54 | 1.04 ms |
| BGE Base, 112 MB | 63 / 80 | 35 / 37 | 43 | 3.52 ms |
| BGE Large, 339 MB | 59 / 80 | 32 / 38 | 42 | 9.60 ms |
| BGE Base + MiniLM, 135 MB | 63 / 80 | 20 / 21 | 59 | 4.68 ms |

**Combined 300 requests, including cases used to choose the agreement rule**

| Router | Exact | Correct direct | Planner | Median |
| --- | ---: | ---: | ---: | ---: |
| D3 Flash Artemis IQ3_M | 227 / 300 | 166 / 176 | 124 | 1,139.62 ms |
| MiniLM, 24 MB | 224 / 300 | 109 / 115 | 185 | 1.01 ms |
| BGE Base, 112 MB | 251 / 300 | 138 / 147 | 153 | 3.46 ms |
| BGE Large, 339 MB | 248 / 300 | 142 / 152 | 148 | 9.94 ms |
| BGE Base + MiniLM, 135 MB | 251 / 300 | 101 / 103 | 197 | 4.89 ms |

The first 338 development cases informed training design. On those, BGE Base
improved from 278 to 296 exact matches. The next 120 cases were held out for
the individual models. BGE Base got 105 right, BGE Large 104, D3 91. An initial
reviewer that averaged confidence then missed three of 44 direct decisions on
a further 100 cases. Requiring both models to qualify individually reduced that
to one of 40 on replay. Those 220 cases informed the agreement policy. The
last 80 were written after locking that policy. These Tater tests are synthetic
and disjoint from the training prompts after normalization.

Across the 300 later cases the strict pair made 103 direct decisions, 101 correct.
The pair made 79 correct direct decisions out of 79 with familiar catalogs and
22 out of 24 with unfamiliar plugins. Both errors involved missing arguments.
One needed the amount of pet food and the other needed the bus number.
The remaining 197 turns went to
planning. Repeating the 130 single-tool cases from the 120 and 100 sets with the
target removed produced zero direct substitutions. Rebuilding the catalog for every
request raised the median to 158 ms. Caching matters for large installations.

### Public English data

Training uses selected English examples from
[Amazon MASSIVE](https://huggingface.co/datasets/AmazonScience/massive)
(FitzGerald et al., 2022, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/))
via the [MTEB distribution](https://huggingface.co/datasets/mteb/amazon_massive_intent).
The loader pins the revision and SHA-256 hashes. It filters to nine mapped families,
combines related labels and removes normalized duplicates. Training excludes collisions
with Hydra's original benchmark. The test split also excludes validation prompts and
training text. This is a subset with Tater labels, unsuitable for comparison with
published full-dataset results.

- On 1,146 held-out requests the intent classifier alone got 1,082 right for
  MiniLM, 1,085 for BGE Base and 1,099 for Large. Public intent evaluation uses
  batches of 16. Quantized embeddings can vary with batch composition.
- Through the actual routing checks with a fixed catalog of 34 capabilities,
  the strict pair routed 656 directly and matched the expected topic on 644
  (98.2%). The 490 remaining requests went to planning. The public labels only
  describe topics. They do not test argument completeness or task success.

### Reproduce the third round

Use the dependencies below. For the local catalog tests, put the same metadata
snapshot in `$lab/catalog.json` **before** training the specialist. A snapshot
contains only tool IDs and short descriptions. Without one, training recognizes
just the built-in benchmark catalog and local catalog cases are omitted.
The generated files stay in the ignored lab directory. Inference needs only
`tokenizer.json`, the ONNX graph, `router.npz`, `multi.npz` and `intents.npz`.
The training cache `features.npz` can be regenerated.

```sh
lab=.runtime/hydra-router-lab
python -m scripts.decision_lab.massive "$lab/massive"
for model in minilm bge large; do
  python -m scripts.decision_lab.train "$model" "$lab/$model" --download
  python -m scripts.decision_lab.train_multi "$lab/$model"
  python -m scripts.decision_lab.train_intents "$lab/$model"
done
TATER_LAB_MODEL="$lab/bge" python -m unittest scripts.decision_lab.test_lab
python -m scripts.decision_lab.public_check "$lab/bge" "$lab/minilm" "$lab/large" --split test
python -m scripts.decision_lab.evaluate --intents "$lab/bge" --final-check --catalog "$lab/catalog.json" --output "$lab/base-last.jsonl"
python -m scripts.decision_lab.evaluate --agreement "$lab/bge" "$lab/minilm" --final-check --catalog "$lab/catalog.json" --output "$lab/pair-last.jsonl"
python -m scripts.decision_lab.compare "$lab/base-last.jsonl" "$lab/pair-last.jsonl"
```

Replace `--final-check` with `--field-check` for the 120 cases, `--audit-check`
for the next 100, `--missing-tools` for the 130 removal checks or `--public-routing`
for the topic comparison. Use a new output file for each test. The same switches
work with `--d3-port` on a trusted server. The scripts have no live deployment hook.

## Multi-question model

The second version adds `multi.npz` beside the existing checkpoint. It follows the idea of
[Clef-2's structured decisions](https://huggingface.co/Cloudflare/clef-2#model) with eight
fixed Hydra questions. It supports text and dynamic tool catalogs. Arbitrary schemas,
generated answers and action execution are outside its scope.

The result retains Hydra's existing route and confidence fields. The additional
`answers` object includes these decisions.

| Field | Meaning |
| --- | --- |
| `route` | Scores for chat, one tool and full planning |
| `tool` | Candidate from the active catalog when the route is one tool |
| `context` | Does this turn depend on earlier messages? |
| `multiple` | Are several outcomes requested? |
| `conditional` | Does an action depend on a condition? |
| `negated` | Is the speaker asking us to avoid an action? |
| `incomplete` | Does the request appear to lack a required detail? |
| `chat` | Does the wording alone sound conversational? |

For example, asking to close the blinds and start music if the sun is out raised both
`multiple` and `conditional`. Hydra received `plan` with no executable tool. Only
`route` and the original Hydra eligibility checks decide whether to skip planning.
The six flags are independent estimates. They can overlap or disagree with the final
decision. Treat their scores as model outputs, not guarantees.

The encoder processes the message and up to four prior user or assistant messages in
one batch. The context classifier uses recency-weighted embeddings and similarity to
recent turns. Tool ranking uses the current message. History is not stored in the
catalog cache. Catalog changes require separate encoding. The auxiliary heads were
trained on 2,269 synthetic turns. The routing classifier trains on out-of-fold scores
and simulated tool catalogs, including cases with a missing capability.

### Second comparison

These 96 fresh cases include 64 with the Hydra benchmark catalog and 32 with the
local 67-tool snapshot. All five runs used identical inputs and the 0.70 threshold.
The original 242 cases were available during development and are excluded here.

| Router | Exact | Direct | Wrong direct | Wrong direct tool | Planner | Median routing time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| D3 Flash Artemis IQ3_M | 71 | 54 | 5 | 4 | 42 | 1,116.35 ms |
| BGE original | 82 | 39 | 3 | 1 | 57 | 3.46 ms |
| BGE multi-question, 111.2 MB | 83 | 32 | 2 | 1 | 64 | 3.92 ms |
| MiniLM original | 78 | 36 | 3 | 0 | 60 | 1.03 ms |
| MiniLM multi-question, 23.7 MB | 80 | 30 | 1 | 0 | 66 | 1.18 ms |

BGE flagged 13 of 16 context-dependent turns, 11 of 11 compound requests, 9 of 9
conditional requests and 6 of 6 negations. False positives were 1, 2, 0 and 1 respectively.
Every case labeled for planning reached that path, including the missed follow-up flags.
One unsupported postcard request went to notifications and a memory question went to
chat. This version still has a coverage cost. Its 32 direct decisions were 30/32 correct.
The difference of one exact match from the original BGE is small. Measure the cost of
the extra planning calls on a wider sample before considering a change to live routing.

On the earlier 120-request regression set, BGE improved from 95 to 98 exact matches.
It made 46 direct decisions instead of 49, including two errors. Both earlier timer
corrections now go to planning. The cases in this set informed development.

### Run the second version

After training the original checkpoints as described below, run the following commands
in the same environment. The new heads train locally with no further downloads.

```sh
lab=.runtime/hydra-router-lab
python -m scripts.decision_lab.train_multi "$lab/bge"
python -m scripts.decision_lab.train_multi "$lab/minilm"
TATER_LAB_MODEL="$lab/bge" python -m unittest scripts.decision_lab.test_lab
TATER_LAB_MODEL="$lab/minilm" python -m unittest scripts.decision_lab.test_lab
python -m scripts.decision_lab.evaluate --multi "$lab/bge" --conversations --output "$lab/bge-new.jsonl"
python -m scripts.decision_lab.evaluate --candidate "$lab/bge" --conversations --output "$lab/bge-first.jsonl"
python -m scripts.decision_lab.compare "$lab/bge-first.jsonl" "$lab/bge-new.jsonl"
```

Use `--catalog "$lab/catalog.json"` on every evaluation to include the extra 32 cases.
The same `--conversations` flag works with `--d3-port`. The evaluation files record scores,
case digests and labels. They omit message text and conversation history.

## What the first comparison found

On this Mac Studio, **BGE was the strongest compact candidate on fresh requests**.
It also deferred substantially more work to the planner. Keep D3 as the live baseline
while improving context handling and measuring complete turn times.

| 120 fresh English requests | Exact route and tool | Direct | Incorrect direct | Incorrect direct tool | Planner | Median routing time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| D3 Flash Artemis IQ3_M | 90 | 76 | 7 | 7 | 44 | 1,161.86 ms |
| MiniLM, 23.6 MB | 86 | 42 | 2 | 0 | 78 | 0.92 ms |
| BGE, 111.1 MB | 95 | 49 | 2 | 0 | 71 | 3.39 ms |

Sizes count the graph, tokenizer and trained weights on disk in decimal MB. Each row
uses the same prompts, tool metadata and Hydra's 0.70 threshold. Exact scores use
Hydra's raw benchmark definition before safeguards. Direct means Hydra would skip
planning for chat or a single tool. Errors in those decisions have the largest impact.
The local test called the already running D3 server over loopback and the CPU candidates
in process. Samples include catalog changes and exclude initial model load. These are
router times only. The benchmark never executed tools or generated final replies.

- The first 80 fresh cases used 20 new plugins, Hydra's 31-tool catalog and a 67-tool
  snapshot. D3, MiniLM and BGE scored 60, 58 and 63 respectively.
- Another 40 Tater requests used the same 67-tool snapshot. Scores were 30, 28 and 32.
  The fixture is local, built from short tool descriptions. Live platform filtering,
  ordering and descriptions can differ.
- A separate 122-case development set informed model design. Scores were 101, 103
  and 96. On Hydra's original 46 cases alone they were 44, 41 and 42. Development
  results are excluded from the fresh table.
- BGE routed two short timer corrections to chat. Both needed earlier context. Its
  fresh direct decisions were 47/49 correct, below a 99% target. One incorrect tool
  selection also occurred during development. A small synthetic suite cannot establish
  parity or safety in real conversations. Future tuning should use new validation cases.

## How the original model works

Training uses synthetic English utterances and 40 sample capabilities. It generates
1,279 labeled turns, 76,800 query and tool pairs and 420 examples distinguishing
read requests from changes. No private chats or D3 outputs are training inputs.

1. The turn classifier scores chat, follow-up, plan and a standalone request.
2. The ranker compares the message with the currently supplied tool names and
   descriptions. It also measures how closely each pair resembles a shared training
   topic. It caches just the last catalog. A change to a description or the allowed IDs
   invalidates that cache. The learned weights contain no list of required plugin IDs.
3. A classifier uses out-of-fold turn scores and the tool ranking to choose the
   Hydra route. Training sometimes removes the correct tool. A separate classifier
   reduces confidence when a tool appears to change state for a read request or vice versa.
4. Hydra applies its usual eligibility, context and confidence checks. The compact
   models use only the presence of recent history. D3 receives the normal conversation
   window. Inputs over 256 tokens raise a routing error, which Hydra handles with full
   planning. Scores still need calibration across platforms and tool counts.

## Reproduce locally

From the Tater checkout use a Python 3.11 environment with Tater's dependencies.
The lab used numpy 2.0.2, tokenizers 0.22.2, onnxruntime 1.26.0, scikit-learn 1.9.1,
threadpoolctl 3.8.0 and huggingface_hub 1.33.0. Training and downloading are separate
from app setup. The optional download flag retrieves only pinned files from the
public encoder repositories. The encoder checks their SHA-256 hashes.

```sh
lab=.runtime/hydra-router-lab
python -m scripts.decision_lab.train minilm "$lab/minilm" --download
python -m scripts.decision_lab.train bge "$lab/bge" --download
python -m unittest scripts.decision_lab.test_lab
TATER_LAB_MODEL="$lab/bge" python -m unittest scripts.decision_lab.test_lab
```

Omit `--download` to retrain offline. The model tests skip when their local checkpoint
is absent. They inject the actual router into an isolated Hydra turn with a simulated
executor and planner. No other process picks up the router.

For D3, set `D3_PORT` to the port of an existing trusted local System One server.
The evaluation client is restricted to loopback. Use a separate output path for
each run. Supply identical options for each model.

```sh
python -m scripts.decision_lab.evaluate --candidate "$lab/minilm" --holdout --output "$lab/mini-test.jsonl"
python -m scripts.decision_lab.evaluate --candidate "$lab/bge" --holdout --output "$lab/bge-test.jsonl"
python -m scripts.decision_lab.evaluate --d3-port "$D3_PORT" --holdout --output "$lab/d3-test.jsonl"
python -m scripts.decision_lab.compare "$lab/d3-test.jsonl" "$lab/mini-test.jsonl" "$lab/bge-test.jsonl"
```

The default runs the development cases. The `--holdout` option selects the first
fresh set. Both work without local metadata and skip their 67-tool sections in that
case. Add `--catalog "$lab/catalog.json"` to include them. Use `--catalog-check`
with the same catalog for the additional 40 cases. The catalog is a JSON array of
objects with `id` and `description` fields. The lab checks that every expected ID exists.
Keep snapshots and results local. The comparison command rejects mismatched cases,
catalogs and thresholds.
