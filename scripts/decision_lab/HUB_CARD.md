---
language:
- en
tags:
- tater
- hydra
- intent-classification
- onnx
- voice-assistant
datasets:
- AmazonScience/massive
base_model:
- sentence-transformers/all-MiniLM-L6-v2
- BAAI/bge-base-en-v1.5
---

<div align="center">
  <a href="https://taterassistant.com">
    <img src="https://huggingface.co/TaterTotterson/Tater-Dual-v1/resolve/main/tater-logo-primary.png" alt="Tater AI Assistant" width="440"/>
  </a>
</div>

# Tater Dual v1

Tater Dual is a lightweight decision model we built for [Tater](https://taterassistant.com), our local-first AI assistant. It works alongside the chat model and runs on your CPU or a supported GPU. Version 1 supports English.

## How Hydra uses Tater Dual

**Hydra** is the part of Tater that plans tasks and coordinates tools. Before building a plan, Hydra can ask Tater Dual whether a direct reply or a single tool is enough. Skipping that planning step can make everyday requests faster.

| What you say | How Hydra can handle it |
| --- | --- |
| “How are you?” | Send the message straight to the chat model. |
| “Turn on the office lights.” | Use the lighting tool without building a full plan. |
| “Make them blue.” | If the previous action succeeded and the target is clear, use the same tool for the office lights. |
| “Turn on the lights, then play some jazz.” | Use the full planner to coordinate both actions in order. |

**Why “Dual”?** Two text encoders, BGE Base and MiniLM, compare the request with the tools available in Tater. Small classifiers also check whether a follow-up fits the last successful action in the same conversation. Hydra skips full planning only when both models agree and its confidence and context checks pass.

Tater Dual only recommends how to proceed. Tater checks permissions, prepares and runs tool calls, and writes the reply. If the request is complex, the models disagree, or Tater Dual is unavailable, Hydra uses its full planner.

[Explore Tater on GitHub](https://github.com/TaterTotterson/Tater) · [View Hydra’s source code](https://github.com/TaterTotterson/Tater/tree/main/hydra)

## Credits

The classifiers were trained on synthetic examples, tool descriptions, and filtered, relabeled English examples from [Amazon MASSIVE](https://huggingface.co/datasets/AmazonScience/massive) by FitzGerald et al. (2022), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

[Model sources and notices](./NOTICE.txt) · [BGE license](./LICENSE-BGE.txt) · [MiniLM license](./LICENSE-MiniLM.txt)
