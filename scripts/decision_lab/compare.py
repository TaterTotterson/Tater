"""Compare runs only when the cases, tool catalogs and thresholds match."""

import argparse
import json
from pathlib import Path
from statistics import median


def compare(runs):
    keys = None
    for name, rows in runs:
        sequence = [(r["key"], r["threshold"]) for r in rows]
        if not sequence or (keys is not None and sequence != keys):
            raise ValueError("Runs must use the same cases, catalogs, order and threshold")
        keys = sequence
        direct = [r for r in rows if r["outcome"] in ("chat", "single_tool")]
        wrong = [r for r in direct if not r["correct"]]
        required = [r for r in rows if r.get("expected") == "plan"]
        yield {
            "name": name, "requests": len(rows),
            # "exact" includes proposed choices that Hydra vetoed. Only
            # accepted shortcuts count towards direct coverage or errors.
            "exact": sum(r["correct"] for r in rows),
            "direct": len(direct),
            "correct_direct_tool": sum(r["correct"] and r["outcome"] == "single_tool" for r in direct),
            "correct_direct_chat": sum(r["correct"] and r["outcome"] == "chat" for r in direct),
            "wrong_direct": len(wrong),
            "wrong_direct_tool": sum(r["outcome"] == "single_tool" for r in wrong),
            "required_planning": len(required),
            "correctly_deferred": sum(r["outcome"] not in ("chat", "single_tool") for r in required),
            "fallback": len(rows) - len(direct),
            "median_ms": round(median(r["ms"] for r in rows), 3),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+")
    args = parser.parse_args()
    results = compare((path.stem, [json.loads(row) for row in path.read_text().splitlines()])
                      for path in args.runs)
    print(json.dumps(list(results), indent=2))


if __name__ == "__main__":
    main()
