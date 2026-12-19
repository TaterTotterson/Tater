# Tater Dual v3 local candidate

The English decision model predicts chat, one tool, or full planning. It can
score tools that were absent from the training catalog. Hydra still decides
which tools the user can access. The decision model never builds arguments
or runs a tool. A correct route measures selection only.

## Training and runtime

Both frozen CPU encoders use a shared scoring method trained separately for
each encoder. The method compares the request with the tool description,
identifier, sample requests, and read versus change evidence. The scorer
learns from competing tools with zero, three or more examples. Each training
query is held out of its own reference set. Separate tool groups calibrate
confidence, including trials where the correct tool was removed.

Training used 1,229 additional unique positive requests generated locally from
public tool metadata, pairs of simulated read and change tools in 24 domains,
and contrasts for prohibitions, explanations, conditions and multiple tasks.
The standalone classifier trained on 18,633 turns including the v2 data.
The test prompts were excluded from the new positive examples. Tater chat
history, credentials, and personal device data were not used for training.

The model caches known references and computes embeddings locally when
new tool definitions appear. New Verbas can provide up to five short sample
requests in `routing_examples`. Examples are optional. Existing natural
language request, query or instruction fields in example calls can also help.
Use synthetic examples that illustrate the operation. Only enabled tools
supplied for this turn can be chosen. Unavailable training tools still compete
as negative evidence. Both encoders must agree at the 0.70 threshold and
pass the completeness and context checks.

## Local CPU results

First choice is the primary model's proposal before the agreement and
confidence checks. Direct selections are measured after those checks.
Full planning gets no credit for selecting the tool.

| Test | Requests | v2 correct direct | v3 correct direct | v3 wrong direct | v3 deferred |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed requests eligible for shortcuts | 32 | 24 | 27 | 0 | 5 |
| One request per tool with all providers enabled | 124 | 51 | 83 | 0 | 41 |
| Lighting with and without prior conversation | 32 | 32 | 32 | 0 | 0 |
| Unfamiliar tools in small catalogs | 144 | 46 | 60 | 0 | 84 |
| Same unfamiliar tools added individually to 67 existing tools | 144 | 15 | 67 | 0 | 77 |
| Eight unfamiliar read and change pairs, descriptions only | 32 | 1 | 6 | 0 | 26 |
| Same pairs with two examples per tool | 32 | 1 | 6 | 0 | 26 |
| Final twelve unfamiliar tools added together | 12 | 2 | 9 | 0 | 3 |

In the 67-tool addition test, v2 proposed the correct tool 91 times and
made three wrong direct selections. V3 proposed it 129 times. The paired
test improved from 23 to 25 correct first choices with examples, with no
increase in direct selections. The final twelve were written after freezing
the candidate and used no samples. V3 got all twelve first choices correct.
This last set is small. The other sets were used during development, and
some sets reuse the same questions with different tool lists.

In the 3,818-case development and regression run, six wrong shortcuts routed
public MASSIVE topic requests to chat. No incorrect direct tool selections
were observed. The 254 missing-tool cases and 1,240 safety contrasts all
deferred. Warm lighting requests took about 7 ms at the median without
history. The median for switching to a new tool on each turn was 30 ms on
this machine. The archive is 106.2 MB.

The largest remaining gap is distinguishing similar operations in unfamiliar
domains. Further evaluation should use entire unseen tool families, including
multiple providers, omitted arguments and actions phrased as questions.
Keep a separate untouched test set for every release decision.
