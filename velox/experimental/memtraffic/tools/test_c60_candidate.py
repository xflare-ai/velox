"""End-to-end corruption regression with offline synthetic PMU evidence only."""

import json
import os
from pathlib import Path
import struct
import tempfile
import unittest

import replay_c60 as c
import summarize_rdpmc as rd


def fixture(rehearsal, path):
    """Use the original local rehearsal with passing endpoint and twin gates."""
    records = list(map(json.loads, rehearsal.read_text().splitlines()))
    header = records[0]
    header.update(source="r2", event_set="R2", clock_note="RAW wall, live service")
    tasks = [t for t in records if t["record"] == "c60"]
    records[-1]["input_pages_check"]["at_end"] = header["input_pages_check"]["at_start"]
    # Give G the exact D walls without changing timed D/T brackets or order.
    for block in range(48):
        g = [t for t in tasks if t["block"] == block and t["mode"] == "G"]
        d = [t for t in tasks if t["block"] == block and t["mode"] == "D"]
        start = g[0]["raw_begin"]
        for a, b in zip(g, d):
            a.update(raw_begin=start, wall=b["wall"], raw_end=start + b["wall"])
            start = a["raw_end"] + 1
    base = dict(
        record="c60_regime",
        placement=tasks[0]["placement_before"],
        node=0,
        siblings=[[3, "1"]],
        tid=10,
        migrations=0,
        clock="CLOCK_MONOTONIC_RAW",
        clocksource="tsc",
        binary="b" * 64,
        inputs={x["table"]: x["sha256"] for x in header["input_files"]},
        events=[[i, *e] for i, e in enumerate(rd.R2_EVENTS)],
    )
    observed = dict(
        thread_siblings_list="2-3",
        online={"3": "1"},
        clocksource="tsc",
        binary=base["binary"],
    )
    for phase in ("approved", "pre", "post"):
        Path(f"{path}.{phase}.json").write_text(
            json.dumps(dict(observed, allocation="synthetic CPU pair"))
        )

    out = [header, dict(base, block=-2, raw=tasks[0]["raw_begin"] - 1, groups=[])]
    groups = []
    with (
        open(str(rehearsal) + ".bin", "rb") as src,
        open(str(path) + ".bin", "wb") as dst,
    ):
        for t in records[1:]:
            if t["record"] == "summary":
                out.append(
                    dict(base, block=48, raw=tasks[-1]["raw_end"] + 2, groups=[])
                )
            out.append(t)
            if t["record"] == "c60_arm":
                if (
                    len(groups) == 16
                    and t["mode"] == header["block_orders"][t["block"] + 1][-1]
                ):
                    out.append(
                        dict(base, block=t["block"], raw=last + 1, groups=groups)
                    )
                    groups = []
                continue
            if t["record"] != "c60":
                continue
            t["clock"] = "live"
            last = t["raw_end"]
            dst.write(src.read(t["length"]))
            if t["mode"] not in "DT":
                continue
            ids = [100 + 4 * t["task"] + i for i in range(4)]
            groups.append([t["task"], ids])
            t.update(tid=10, perf_ids=ids, checks=[])
            bias = 100000 - t["task"] * 10
            off = (1 << 47) - 1
            for name in ["before", "after"]:
                p = t[name]
                p[5] = p[6] = 10000 + p[5]
                p[8::2] = ids
                p[7::2] = [v + bias for v in p[7::2]]

                def snap(start):
                    return [
                        start,
                        start + 1,
                        1,
                        *[
                            [
                                ids[i],
                                2 * p[5],
                                i + 1,
                                True,
                                48,
                                off,
                                p[5],
                                p[6],
                                v + off + 2,
                                v,
                                0,
                                "",
                            ]
                            for i, v in enumerate(p[7::2])
                        ],
                    ]

                t["checks"].append([2, snap(p[0] - 2), snap(p[1] + 1)])
            if t["mode"] == "T":
                dst.write(src.read(7536 * 88))
                packets = bytearray(src.read(576 * 352))
                for packet in range(576):
                    for i in range(4):
                        pos = packet * 352 + 32 + 80 * i
                        fields = list(struct.unpack_from("<10Q", packets, pos))
                        fields[5] = off
                        fields[6] += 10000
                        fields[7] += 10000
                        fields[0] = 2 * fields[6]
                        fields[8] += bias + off + 2
                        fields[9] += bias
                        struct.pack_into("<10Q", packets, pos, *fields)
                dst.write(packets)
    return out, tasks


@unittest.skipUnless(
    os.getenv("C60_PASS_REHEARSAL"), "Set C60_PASS_REHEARSAL to the 2014a59f1 rehearsal"
)
class Candidate(unittest.TestCase):
    def test_would_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "candidate"
            records, tasks = fixture(Path(os.environ["C60_PASS_REHEARSAL"]), path)

            def replay():
                path.write_text("".join(json.dumps(x) + "\n" for x in records))
                return c.replay(path, Path(os.environ["C60_DIR"]), regime=False)

            self.assertEqual(replay()["verdict"], "PASS")
            header = records[0]
            for row, key, bad, reason in [
                (header, "measured_cpu_package", 1, "measured_cpu_package"),
                (
                    header["input_pages_check"]["at_start"],
                    "all_on_node",
                    False,
                    "full page",
                ),
                (header, "num_imcs", 8, "num_imcs"),
                (tasks[41], "cpu_activity", None, "UNRESOLVED missing CPU activity"),
            ]:
                with self.subTest(key=key):
                    original = row.pop(key)
                    if bad is not None:
                        row[key] = bad
                    with self.assertRaisesRegex(ValueError, reason):
                        replay()
                    row[key] = original
            # A missing checkpoint must not hide corrupt PMU slots.
            records.pop(1)
            slot = tasks[16]["checks"][0][1][3]
            for bad in ([], None, slot[:3] + [False] + slot[4:]):
                tasks[16]["checks"][0][1][3] = bad
                with self.assertRaises((TypeError, ValueError)) as error:
                    replay()
                self.assertNotIn("UNRESOLVED", str(error.exception))
