"""C60 replay only. No perf events or access to a local PMU."""

import copy
import json
import os
import unittest
import tempfile
from pathlib import Path

import replay_c60 as c
import summarize_rdpmc as rd


class LiveEvidence(unittest.TestCase):
    ids = [200, 203, 205, 207]

    def test_slots(self):
        # Negative width-8 count, plus offset. Preserve unsigned high bits.
        slot = [2, 3, 8, 0, 1, 127, 9, 9, 0x1FE, 125]
        for field, bad in (
            (0, 3),
            (1, 4),
            (2, 9),
            (3, 8),
            (4, 0),
            (7, 8),
            (8, 256),
            (9, 126),
        ):
            with self.subTest(field=field):
                group = c.LiveGroup(self.ids)
                group.slot(0, *slot)
                corrupt = slot.copy()
                corrupt[field] = bad
                with self.assertRaises(ValueError):
                    group.slot(0, *corrupt)
        for raw, value in ((253, 124), (129, 0)):
            group = c.LiveGroup(self.ids)
            group.slot(0, *slot)
            with self.assertRaisesRegex(ValueError, "raw"):
                group.slot(0, *slot[:-2], raw, value)

    def test_compensated_wrap(self):
        group = c.LiveGroup(self.ids)
        group.slot(0, 2, 1, 8, 0, 1, 127, 1, 1, 255, 126)
        with self.assertRaisesRegex(ValueError, "wrapped"):
            group.slot(0, 4, 1, 8, 0, 1, 128, 2, 2, 0, 128)

    def test_sequence(self):
        for seq, offset, time in [
            (18, 0, 5),
            (20, 1, 5),
            (20, 0, 6),
            (20 + 2**31, 0, 5),
        ]:
            group = c.LiveGroup(self.ids)
            group.slot(0, 20, 1, 48, 0, 1, 0, 5, 5, 9, 9)
            group.slot(0, 20, 1, 48, 0, 1, 0, 5, 5, 10, 10)
            with self.assertRaisesRegex(ValueError, "seqlock"):
                group.slot(0, seq, 1, 48, 0, 1, offset, time, time, 11, 11 + offset)
            group.slot(0, 22, 1, 48, 0, 1, 1, 6, 6, 11, 12)
        group = c.LiveGroup(self.ids)
        group.slot(0, 2**32 - 2, 1, 48, 0, 1, 0, 5, 5, 1, 1)
        with self.assertRaisesRegex(ValueError, "wrap"):
            group.slot(0, 0, 1, 48, 0, 1, 0, 5, 5, 2, 2)

    def test_ids(self):
        for ids in (None, [], self.ids[:3], [1, 2, 3, 4], [1, 2, 3, 3], [0, 2, 3, 5]):
            with self.assertRaises(ValueError):
                c.LiveGroup(ids)

    def test_source(self):
        fake = dict(
            record="header",
            source="fake",
            event_set="fake R2",
            clock_note="RAW wall, rehearsal service",
        )
        live = dict(
            fake, source="r2", event_set="R2", clock_note="RAW wall, live service"
        )
        t = dict(mode="T", clock="rehearsal")
        u = dict(t, clock="live", perf_ids=self.ids, checks=[[], []])
        self.assertEqual(c.source_domain([fake], [t]), "rehearsal")
        self.assertEqual(c.source_domain([live], [u]), "live")
        for h, ts in [
            (fake, [u]),
            (live, [t]),
            (live, [t, u]),
            (fake, [t, dict(t, clock="script")]),
            (live, [dict(t, clock="live")]),
            (fake, [dict(u, clock="rehearsal")]),
            (live, [u, u]),
        ]:
            with self.assertRaises(ValueError):
                c.source_domain([h], ts)

    @unittest.skipUnless(os.getenv("C60_LOG"), "Set C60_LOG for placement evidence")
    def test_acquisition(self):
        records = list(
            map(json.loads, Path(os.environ["C60_LOG"]).read_text().splitlines())
        )
        header, summary = records[0], records[-1]
        tasks = [r for r in records if r["record"] == "c60"]

        def verify():
            c.live_acquisition(
                header, summary, tasks, len(header["measured_cpu_siblings"])
            )

        verify()
        t = tasks[41]
        for obj, key, value in [
            (header, "package", 1),
            (header, "measured_cpu_package", 1),
            (header, "execution_mode", "parallel"),
            (header, "query", 4),
            (header, "statement", 2),
            (header, "num_counters", 3),
            (header, "num_imcs", 8),
            (header["input_pages_check"]["at_start"], "all_on_node", False),
            (summary["input_pages_check"]["at_end"], "node", 1),
            (summary["input_pages_check"]["at_end"], "pages", 136),
            (t["placement_after"], "pages_checked", 135),
            (t["cpu_activity"]["measured_cpu"], "cpus", 2),
            (t["cpu_activity"], "measured_cpu", None),
            (t, "cpu_activity", None),
            (t, "thread_cpu", tasks[0]["thread_cpu"]),
            (t, "process_cpu", tasks[0]["process_cpu"]),
        ]:
            with self.subTest(key=key):
                old = obj[key]
                obj[key] = value
                with self.assertRaises(ValueError):
                    verify()
                obj[key] = old
        if header["measured_cpu_siblings"]:
            del t["cpu_activity"]["measured_cpu_sibling"]
            with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                verify()

    def test_external_observations(self):
        with tempfile.TemporaryDirectory() as directory:
            devices = Path(directory)
            path = devices / "c60"

            def field(name, value):
                f = devices / name
                f.parent.mkdir(parents=True, exist_ok=True)
                f.write_text(value + "\n")
                return f

            binary = field("exe", "test binary")
            field("cpu/cpu2/topology/thread_siblings_list", "2-3")
            field("cpu/cpu3/online", "1")
            field("clocksource/clocksource0/current_clocksource", "tsc")
            obs = c.observe(binary, devices)

            def save(approved, observed):
                for phase in ("pre", "post"):
                    field("c60." + phase + ".json", json.dumps(observed))
                field("c60.approved.json", json.dumps(approved))

            approval = dict(
                obs, allocation="test allocation", thread_siblings_list="2,3"
            )
            save(approval, obs)
            records = [dict(record="header", measured_cpu_siblings=[3])] + [
                dict(
                    record="c60_regime",
                    clocksource="tsc",
                    binary=obs["binary"],
                    siblings=[[3, "1"]],
                )
                for _ in range(51)
            ]
            self.assertEqual(c.external_environment(path, records), 1)
            for changes in [
                dict(clocksource="hpet"),
                dict(binary="f" * 64),
                dict(online={"3": "0"}),
                dict(thread_siblings_list="2,4", online={"4": "1"}),
            ]:
                # Pre, post and approval agree with one another but disagree
                # with the capture.
                other = dict(approval, **changes)
                save(other, other)
                with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                    c.external_environment(path, records)
                save(approval, other)
                with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                    c.external_environment(path, records)
            save(approval, obs)
            records[-1]["binary"] = "0" * 64
            records[-1]["unrelated"] = obs["binary"]
            with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                c.external_environment(path, records)
            records[-1]["binary"] = obs["binary"]
            records[0]["measured_cpu_siblings"] = []
            for r in records[1:]:
                r["siblings"] = []
            single = dict(obs, thread_siblings_list="2", online={})
            save(single, single)
            with self.assertRaisesRegex(ValueError, "allocation"):
                c.external_environment(path, records)
            save(dict(single, allocation="test SMT disabled"), single)
            self.assertEqual(c.external_environment(path, records), 0)
            Path(str(path) + ".post.json").unlink()
            with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                c.external_environment(path, records)

    def test_regime(self):
        header = dict(
            record="header",
            measured_cpu_siblings=[3],
            input_files=[dict(table="item", sha256="a" * 64)],
        )
        sample = dict(
            record="c60_regime",
            placement=dict(cpu=2, affinity=[2], pages_checked=10, pages_on_node=10),
            node=0,
            siblings=[[3, "1"]],
            tid=42,
            migrations=5,
            clock="CLOCK_MONOTONIC_RAW",
            clocksource="tsc",
            binary="b" * 64,
            inputs=dict(item="a" * 64),
            events=[[i, *v] for i, v in enumerate(rd.R2_EVENTS)],
            groups=[],
        )
        records = [header] + [dict(sample, block=b, raw=b + 3) for b in range(-2, 49)]
        self.assertEqual(c.regime_evidence(records, [], False), [])
        self.assertTrue(c.regime_evidence(records, [], True))
        for k, v in dict(
            node=1,
            migrations=6,
            siblings=[[3, "0"]],
            tid=43,
            clocksource="hpet",
            clock="MONOTONIC",
            binary="c" * 64,
            inputs={},
            placement=dict(sample["placement"], cpu=3),
        ).items():
            with self.subTest(field=k):
                edited = copy.deepcopy(records)
                edited[12][k] = v
                self.assertIn(k, c.regime_evidence(edited, [], False))
                self.assertIn(k, c.regime_evidence(edited, [], True))
                del edited[12][k]
                with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
                    c.regime_evidence(edited, [], False)
        with self.assertRaisesRegex(ValueError, "UNRESOLVED"):
            c.regime_evidence(records[:-1], [], False)
        records[2]["events"] = list(reversed(sample["events"]))
        with self.assertRaisesRegex(ValueError, "mapping"):
            c.regime_evidence(records, [], False)

    def test_containment(self):
        def snap(t, v):
            return [
                t,
                t + 1,
                1,
                *[
                    [ident, 2, i + 1, True, 48, 0, 3, 3, v, v, 0, ""]
                    for i, ident in enumerate(self.ids)
                ],
            ]

        def packet(t, v):
            return [
                t,
                t + 1,
                88,
                0,
                4,
                t,
                t,
                *[x for ident in self.ids for x in (v, ident)],
            ]

        a, b = [2, snap(1, 10), snap(5, 12)], [2, snap(9, 19), snap(13, 21)]
        task = dict(
            before=packet(3, 11), after=packet(11, 20), checks=[a, b], raw_end=15
        )

        def finish(t, delta):
            group = c.LiveGroup(self.ids)
            group.bracket(t["before"], t["checks"][0])
            group.finish(t, {1: [0] * 3 + [4] * 4, 2: [0] * 3 + [delta] * 4})

        finish(task, 5)
        impossible = copy.deepcopy(task)
        for _, pre, post in impossible["checks"]:
            for snap in (pre, post):
                for slot in snap[3:]:
                    slot[6:8] = [c.MASK, c.MASK]
        with self.assertRaisesRegex(ValueError, "leader page"):
            finish(impossible, 5)
        with self.assertRaisesRegex(ValueError, "containment"):
            finish(task, 6)
        for index, value in ((8, 10), (7, 22), (5, 0)):
            edited = copy.deepcopy(task)
            edited["after"][index] = value
            with self.assertRaises(ValueError):
                finish(edited, 5)
        b[1][3][0] += 1
        with self.assertRaises(ValueError):
            finish(task, 5)

    @unittest.skipUnless(
        os.getenv("C60_R2_SCREEN"), "Set C60_R2_SCREEN for archived GNR"
    )
    def test_archived(self):
        records = list(
            map(json.loads, Path(os.environ["C60_R2_SCREEN"]).read_text().splitlines())
        )
        self.assertEqual(
            rd.check_events(
                records, next(r for r in records if r["record"] == "header")
            ),
            "R2",
        )
        ids = [
            r["id"]
            for r in records
            if r["record"] == "counter" and r["family"] == "thread"
        ]
        group = c.LiveGroup(ids)
        runs = 0
        for r in records:
            if r["record"] == "check":
                self.assertTrue(r["valid"])
                group.bracket(r["packet"], [r["cpu"], r["a"], r["b"]])
                if r["scope"] == "run_before":
                    before = r["packet"][7::2]
                if r["scope"] == "run_after":
                    for i, direct in enumerate(r["packet"][7::2]):
                        self.assertLessEqual(end[i] - start[i], direct - before[i])
                    runs += 1
            elif r["record"] == "run":
                start, end = map(group.snapshot, r["core"])
        self.assertEqual(runs, 438)
