# Tater Dual v1 update

The public [v1 package](https://huggingface.co/TaterTotterson/Tater-Dual-v1/tree/b0bd506300744776600fd6a39d715fade629df11)
adds `continuations.npz` to the eleven unchanged inference assets from the
[previous v1 revision](https://huggingface.co/TaterTotterson/Tater-Dual-v1/tree/307500ae6cf063098c331f9ff6e155d6a8fd5d98).
This file contains a request classifier and a prior-action classifier for
each encoder. A clear follow-up can use the same tool when both encoders
agree and Hydra verifies the previous action in the same conversation.

The packaged classifiers reproduced all 5,842 routing outcomes from the
test build that carried these weights inside the app. The run included
1,100 correct direct tool selections, no incorrect direct tool selections,
176 correct direct chat decisions and five incorrect chat decisions.
All 3,210 cases requiring planning went to the planner.

## Earlier ranking experiments

The v3 and v4 labels below identify experiments. Users see Tater Dual v1.

The local v4 package is ready for the English decision routing update with
Hydra's full planner available. Retain the 0.70 threshold, agreement between
both encoders, the current tool permissions and the missing-detail checks.
The model selects a route. Hydra and the selected tool still handle arguments,
authorization and execution.

## What changed

The BGE Base and MiniLM encoders remain frozen. New classifiers compare
requests with tool descriptions, optional examples and competing operations.
The ranking step learns from similar operations, including cases where only
the wrong operation is available. An independent classifier looks for
conditions, delays, corrections, negation, missing context and combined tasks.
The final check compares the requested operation with the one an unfamiliar
tool offers. A conflict between a general answer and a specialized tool can
send the turn back to Hydra.

Training used 2,241 new distinct English requests generated locally from
public metadata for all 124 catalog entries, 120 simulated capabilities in
read/change pairs, and 54,156 examples for the request wording classifier.
No private chats, account data or device logs were needed. Both encoders use
the same decision policy. Existing packages still use their original heads.

A newly installed Verba can participate immediately using its description.
Authors can supply up to five short synthetic requests in `routing_examples`.
Tater also considers natural language examples in the plugin's declared
usage and example calls. Examples should demonstrate the actual operation.
New or changed definitions must earn their own scores. Changing the active
tool list refreshes the in-memory index.

## Matched CPU evaluation

Both versions saw the same 5,842 cases in the same order at 0.70.
The evaluation checked case hashes, which include the tools and history.
Several suites reuse requests with different catalogs or context. Each case
measures one routing decision.

| Accepted behavior | v3 | v4 |
| --- | ---: | ---: |
| Correct direct tool selections out of 1,999 eligible requests | 1,003 | 1,101 |
| Incorrect direct tool selections across all cases | 44 | 0 |
| Correct direct chat answers out of 633 eligible requests | 203 | 176 |
| Incorrect chat shortcuts | 7 | 5 |
| Required handoffs to Hydra | 3,165 / 3,210 | 3,210 / 3,210 |
| All handoffs, including uncertain requests | 4,585 | 4,560 |
| Correct accepted shortcuts | 1,206 / 1,257 | 1,277 / 1,282 |

The earlier 3,818-case suite had no wrong direct tool calls for either
version. The expanded tests exposed 40 premature calls in v3 on 1,496
delayed, conditional, reported and similar requests, plus four substitutions
when an unfamiliar operation was removed. V4 deferred all of those cases.

| Selected checks | v3 correct direct | v4 correct direct |
| --- | ---: | ---: |
| Mixed eligible requests | 27 / 32 | 30 / 32 |
| One request per tool, full inventory | 83 / 124 | 105 / 124 |
| Lights with and without history | 32 / 32 | 32 / 32 |
| One new tool added to 67 existing tools | 67 / 144 | 73 / 144 |
| Closely related new operations using descriptions alone | 6 / 32 | 14 / 32 |
| Same operations with two example requests each | 6 / 32 | 16 / 32 |
| Earlier blind test with 12 unfamiliar tools together | 9 / 12 | 8 / 12 |

For the 144 additions the primary model proposed the right tool 131 times.
The final system accepted 73 and left 71 to full planning. The other 13
proposals did not result in wrong direct calls. Requiring agreement means
even some correct proposals take the longer path. The raw `exact` count
fell from 4,347 to 3,765 largely because low-confidence proposals retained
their initial label while the actual decision deferred. Measure the final
outcome before judging a shortcut.

## Fresh checks and limits

The first reserved 68 cases exposed a timer with a missing duration and
two substitutions when the requested operation was absent. A second 64
cases exposed two conflicts with a generic tool or chat. Those sets became
regression tests after the fixes. The candidate deferred all 64 required
handoffs across the two sets and made 33 correct shortcuts.

A final 48 cases were written after freezing the candidate. A duplicate
printer question found in older training data was replaced and both versions
were rerun with the revised set. V4 made 9 correct direct decisions on 16
everyday requests and 7 on 16 new operations, and deferred all 16 removals.
It made 16 correct shortcuts, 32 handoffs and zero wrong shortcuts on the
revised sample. The sample is small and synthetic. Use a fresh set of
unfamiliar tool families before the next model comparison.

The five remaining mistakes were chat shortcuts on the public English
MASSIVE topic mapping, with one music, two search and two weather labels.
Some utterances are ambiguous in isolation. All five were counted as misses.
The model is conservative with new tools and short or ambiguous requests.
These checks give no guarantee for unseen phrasing, non-English input,
actual tool execution or task completion after handoff.

## Earlier v4 package verification

The offline macOS test copy installed the archive in a temporary directory,
verified the 11 assets, loaded on CPU, and replayed the full 5,842 cases
through the bundled router. The app passed local signature verification
before and after the run. The median was 6.1 ms across the full suite,
7.1 ms on warm lighting requests and 32.5 ms when adding a different tool
each turn. Rebuilding a large changed catalog can exceed 100 ms. These are
local routing times. Hardware acceleration and other operating systems were
not benchmarked for this candidate.

## Public v1 package with conversation classifiers

- Model ID `tater-dual-v1`
- Archive size 108,398,327 bytes, installed model assets 143,832,983 bytes
- Archive SHA-256 `c97cc2d97f1a9ca305546a59407e9622589b87e8a6c65b29afd2d29b48ac81f8`
- Config SHA-256 `e2cd64a4696b8b960ddcfa9ca3b9cd3736a92e0d1ecfde17ec14bb508c8f22d3`

The updated downloader pins the public revision and repairs older cached
assets during startup when enabled. The original revision remains available
to older builds. The public download was verified against an isolated copy
of the previous v1 cache and loaded again offline. See the
[lab instructions](README.md) for the reproduction commands.
