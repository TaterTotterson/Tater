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

Tater Dual is a lightweight English model that helps an assistant decide how to handle a request. It runs locally on a CPU and can choose between conversation, a single tool call, and planning a more complex task.

| Example | Suggested route |
| --- | --- |
| “How are you?” | Chat |
| “Turn on the office lights.” | Use one tool |
| “Make them blue.” | Reuse the same tool if the previous action succeeded and the target is clear |
| “Turn on the lights, then play some jazz.” | Plan both steps |

Two text encoders, BGE Base and MiniLM, compare the request with the available tools. Small classifiers check whether a follow-up fits the previous action. Both encoders must agree before the assistant can skip planning.

Tater Dual suggests a route. The assistant handles permissions, runs tools, and writes replies.

## Credits

The classifiers were trained on synthetic examples, tool descriptions, and filtered, relabeled English examples from [Amazon MASSIVE](https://huggingface.co/datasets/AmazonScience/massive) by FitzGerald et al. (2022), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

[Model sources and notices](./NOTICE.txt) · [BGE license](./LICENSE-BGE.txt) · [MiniLM license](./LICENSE-MiniLM.txt)
