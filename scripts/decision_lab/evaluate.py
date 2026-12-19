"""Local, routing-only comparison. Never enter the planner or run a tool."""
import argparse
import asyncio
import hashlib
import http.client
import json
import math
from pathlib import Path
import statistics
import time
from unittest.mock import patch

from .cases import suites


def d3_client(port):
    def predict(model, *, state, questions, timeout):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
        try:
            connection.request("POST", "/v1/systemone", json.dumps(dict(state=state, questions=questions)),
                               {"Content-Type": "application/json"})
            response = connection.getresponse()
            if response.status != 200:
                raise RuntimeError(f"Decision server returned HTTP {response.status}")
            return json.loads(response.read())
        finally:
            connection.close()
    return predict


async def measure(predict, output, catalog=None, threshold=0.70, *, cases=suites):
    import hydra

    rows = []
    with output.open("w") as out:
        for group, case, tools in cases(catalog):
            ids = {x["id"] for x in tools}
            if case.get("tool") and case["tool"] not in ids:
                raise ValueError(f"Missing evaluation tool {case['tool']}")
            history = case.get("history", [])
            message = case["message"]
            start = time.perf_counter()
            result = await predict(model="benchmark", current_user_text=message, platform="benchmark",
                                   available_tools=tools, recent_history=history)
            ms = (time.perf_counter() - start) * 1000
            outcome = hydra._decision_route_outcome(result, threshold=threshold, current_user_text=message,
                                                    recent_history=history, available_tool_ids=ids)
            expected = case["expected"]
            correct = result["choice"] == expected and (
                expected == "plan" or result["tool"] == case.get("tool", ""))
            key = hashlib.sha256(json.dumps([case, tools], sort_keys=True).encode()).hexdigest()
            row = dict(group=group, key=key, correct=correct, outcome=outcome, expected=expected,
                       target=case.get("tool", ""), ms=round(ms, 3), threshold=threshold,
                       **{k: result[k] for k in ("choice", "probability", "tool", "tool_probability")})
            if "tags" in case and "answers" in result:
                row["tags"] = case["tags"]
                row["flags"] = [k for k, answer in result["answers"].items()
                                if answer.get("type") == "boolean" and answer["value"]]
            if result.get("missing_details"):
                row["missing_details"] = result["missing_details"]
            print(json.dumps(row), file=out, flush=True)
            rows.append(row)
    summary(rows)


def summary(rows):
    print("suite      total exact direct wrong  chat tools   p50 ms   p95 ms")
    for group in [*dict.fromkeys(row["group"] for row in rows), "all"]:
        subset = [row for row in rows if group == "all" or group == row["group"]]
        direct = [row for row in subset if row["outcome"] in ("chat", "single_tool")]
        ms = sorted(row["ms"] for row in subset)
        print(f"{group:10} {len(subset):5} {sum(r['correct'] for r in subset):5} {len(direct):6}"
              f" {sum(not r['correct'] for r in direct):5} {sum(r['outcome']=='chat' for r in direct):5}"
              f" {sum(r['outcome']=='single_tool' for r in direct):5} {statistics.median(ms):8.2f}"
              f" {ms[math.ceil(len(ms)*.95)-1]:8.2f}")
    annotated = [row for row in rows if "flags" in row]
    if annotated:
        print("question      true positives / positives    false positives")
        for name in ("context", "multiple", "conditional", "negated"):
            positives = [r for r in annotated if name in r["tags"]]
            predicted = [r for r in annotated if name in r["flags"]]
            hits = sum(name in r["tags"] for r in predicted)
            print(f"{name:14} {hits:4} / {len(positives):4}                  {len(predicted) - hits:4}")


def main():
    import hydra
    from .audit_check import audit_check, missing_tools
    from .catalog_check import catalog_check
    from .conversation_check import conversations
    from .detail_check import detail_check
    from .field_check import field_check
    from .final_check import final_check
    from .qualification import qualification
    from .release_check import release_check
    from .holdout import holdout

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--d3-port", type=int, help="Port of an already running local D3 server")
    mode.add_argument("--candidate", type=Path)
    mode.add_argument("--multi", type=Path, help="Candidate folder containing router.npz and multi.npz")
    mode.add_argument("--intents", type=Path, help="Third round model with intents.npz")
    mode.add_argument("--agreement", type=Path, nargs=2, metavar=("PRIMARY", "REVIEWER"))
    mode.add_argument("--tater", type=Path, help="Tater dual model with missing-detail checks")
    parser.add_argument("--threshold", type=float, default=.70)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--catalog", type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--holdout", action="store_true")
    group.add_argument("--catalog-check", action="store_true")
    group.add_argument("--conversations", action="store_true")
    group.add_argument("--field-check", action="store_true")
    group.add_argument("--final-check", action="store_true")
    group.add_argument("--detail-check", action="store_true")
    group.add_argument("--qualification", action="store_true")
    group.add_argument("--release-check", action="store_true")
    group.add_argument("--shortcut-check", action="store_true",
                       help="Check full Shop inventory, live-format metadata and disabled tools")
    group.add_argument("--audit-check", action="store_true")
    group.add_argument("--missing-tools", action="store_true", help="Measure direct substitutions")
    group.add_argument("--public-routing", action="store_true",
                       help="Compare direct decisions with MASSIVE topics, not argument completeness")
    args = parser.parse_args()
    if not 0 < args.threshold <= 1:
        parser.error("Threshold must be greater than zero and at most one")
    cases = suites
    if args.catalog_check:
        cases = catalog_check
    if args.holdout:
        cases = holdout
    if args.conversations:
        cases = conversations
    if args.field_check:
        cases = field_check
    if args.final_check:
        cases = final_check
    if args.detail_check:
        cases = detail_check
    if args.qualification:
        cases = qualification
    if args.release_check:
        cases = release_check
    if args.shortcut_check:
        if not args.catalog:
            parser.error("--shortcut-check requires a full inventory from tool_catalog")
        from .shortcut_check import check
        cases = check
    if args.audit_check:
        cases = audit_check
    if args.missing_tools:
        cases = missing_tools
    if args.public_routing:
        if not args.catalog:
            parser.error("--public-routing needs --catalog beside the MASSIVE folder")
        from .public_check import public_routing
        cases = public_routing
    if args.d3_port:
        with patch.object(hydra, "run_llama_cpp_decision_model", d3_client(args.d3_port)):
            asyncio.run(measure(hydra._run_decision_router, args.output, args.catalog, args.threshold, cases=cases))
    else:
        if args.tater:
            from tater.llm.decision.router import TaterRouter
            router = TaterRouter(args.tater)
        elif args.agreement:
            from tater.llm.decision.agreement import AgreementRouter
            router = AgreementRouter(*args.agreement)
        elif args.intents:
            from tater.llm.decision.intents import IntentRouter
            router = IntentRouter(args.intents)
        elif args.multi:
            from tater.llm.decision.multi import MultiRouter
            router = MultiRouter(args.multi)
        else:
            from tater.llm.decision.model import Router
            router = Router(args.candidate)
        asyncio.run(measure(router.route, args.output, args.catalog, args.threshold, cases=cases))


if __name__ == "__main__":
    main()
