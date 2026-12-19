# Tater Dual v2 candidate results

This is a local English routing model. It chooses between direct chat,
a single enabled capability, and full Hydra planning. A shortcut is correct
only if it matches the expected route and tool. The planner can still handle
a request when the router declines the shortcut. These measurements cover
routing, without measuring the outcome of executing a device action.

## Training

The local Shop checkout supplied 71 Verbas and 29 tools exposed by nine of
the twelve Cores. Meshtastic, RSS and Reachy did not declare separate Hydra
tools in that checkout. The app supplied 19 standard kernel tools, four media
tools, and Terminal. The training and evaluation files cover all 124 IDs.
This inventory comes from local development sources and may differ from
published versions. It contains no credentials or enabled-state information.

The two frozen ONNX encoders each received a 130-class intent classifier,
a retrained conversation-dependence classifier, and a classifier for standalone
requests, chat, prohibitions and dependent requests. Training used 13,682
deduplicated examples from synthetic utterances, tool examples and the English
Amazon MASSIVE training split, plus 1,478 additional paired examples for the
standalone classifier. The request completeness check used 10,278 examples.
These counts overlap across classifiers. The model was trained without user
chat logs or device histories. The prior v1 embedding caches and public test
split are excluded from the new training corpus.

Both models must agree and meet the 0.70 threshold. A disabled provider cannot
be selected through a legacy alias for a different trained provider. Unknown
plugins can use the generic description matcher. Permissions, validation,
argument generation and execution remain separate. All CPU tests used local
inference. No action was sent to a physical device.

## Routing results

The combined run used 3,818 cases. These are development and regression tests.
Some cases informed improvements, including disabled-tool examples and requests
for countdowns with no duration. The stress cases deliberately reuse familiar
vocabulary. Counts should not be interpreted as a production success rate.

| Cases | Requests | Correct direct routes | Wrong direct routes | Full planning |
| --- | ---: | ---: | ---: | ---: |
| Lighting without previous messages | 16 | 16 | 0 | 0 |
| Lighting after another lighting request | 16 | 16 | 0 | 0 |
| Mixed app set, including 8 expected plans | 40 | 24 | 0 | 16 |
| One per tool, competing providers included | 124 | 51 | 0 | 73 |
| Paired actions, deferrals and conversation | 80 | 33 | 0 | 47 |
| Additional everyday requests | 48 | 22 | 0 | 26 |
| Other Hydra regression cases | 854 | 259 | 0 | 595 |
| Target removed from the available tools | 254 | 0 | 0 | 254 |
| Synthetic conditions, prohibitions and instructions | 1,240 | 0 | 0 | 1,240 |
| English MASSIVE mapped topics | 1,146 | 540 | 7 | 599 |

In the same 67-tool configuration using Hydra-formatted descriptions, v1
routed zero of the 16 lighting requests directly and 14 of the 32 eligible
mixed requests correctly. With all 124 competing capabilities, v1 chose 17
correct shortcuts and five incorrect tools. On the public topic set v1 made
601 shortcuts with nine mismatches. V2 made fewer direct decisions there.
Six v2 mismatches chose chat, and one chose web search instead of calendar.
Public topic labels do not establish whether an action was sufficiently specified.

Median time was about 5 ms for warm, standalone lighting requests and 10 ms
with recent conversation. Rebuilding a changed inventory is more expensive.
The stress test that removed a different tool on each turn took about 652 ms
at the median for 123 remaining tools. This is a local CPU measurement.

The v2 archive is about 102 MB and its eleven assets occupy 137 MB. The
packaged test used a separate local directory. The production model pins
and the published Hugging Face repository are unchanged.
