"""Entry point for the llama.cpp subprocess workers."""

import os
import sys

from tater.llm import runtime


def main() -> None:
    if runtime._LLAMA_CPP_ENGINE_WORKER_ARG in sys.argv[1:]:
        runtime._llama_cpp_engine_worker_main()
        os._exit(1)
    if runtime._LLAMA_CPP_VISION_WORKER_ARG in sys.argv[1:]:
        runtime._llama_cpp_vision_worker_main()
        os._exit(1)


if __name__ == "__main__":
    main()
