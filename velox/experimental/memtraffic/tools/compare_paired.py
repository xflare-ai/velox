"""Compare paired fake runs with identical fixed seeds and input."""
import json
import sys
from itertools import zip_longest


def signature(r):
    keys = {"record", "execution", "mode", "family", "pipeline", "operator",
            "plan_node", "method", "ordinal", "selected_ordinal", "counts",
            "outcome", "read_bytes", "write_bytes", "family_snapshots", "values"}
    values = {k: v for k, v in r.items() if k in keys or k.endswith("_sha256")}
    for name in ("imc", "b2cmi", "interval"):
        if isinstance(r.get(name), dict) and "boxes" in r[name]:
            values[name] = [b["counts"] for b in r[name]["boxes"]]
    return sorted(r), values


def compare(old, new):
    for suffix in ("", ".calls.jsonl", ".results.jsonl"):
        with open(old+suffix) as a, open(new+suffix) as b:
            for i, (x, y) in enumerate(zip_longest(a, b), 1):
                if not x or not y or signature(json.loads(x)) != signature(json.loads(y)):
                    raise ValueError((suffix, i))
            print(suffix or "main", i, "matched")


if __name__ == "__main__":
    compare(*sys.argv[1:])
