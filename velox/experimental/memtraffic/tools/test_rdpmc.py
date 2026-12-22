"""Set RDPMC_LOGS to the fake run directory for end-to-end mutation tests."""
import contextlib
import copy
import io
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import summarize_rdpmc as rd
import replay_c60 as c60

LOGS = os.getenv("RDPMC_LOGS")
CATALOG = Path(os.getenv("RDPMC_EVENTS", "/tmp/bm87/events.json"))


def launch_metadata(events, **labels):
    header = dict(record="header", design="controls", source="imc", **labels)
    counters = [dict(record="counter", family="thread", index=i, event=name,
                     config=config, config1=mask, type=4)
                for i, (name, config, mask) in enumerate(events)]
    return "".join(json.dumps(r)+"\n" for r in [header, *counters]).encode()


class Compact(unittest.TestCase):
    def test_schedule(self):
        warmup, *orders = rd.compact_schedule()
        self.assertEqual(warmup, "GMC")
        self.assertEqual(orders, ["CMG", "GMC", "MCG", "CGM", "GCM", "MGC"])

    def test_traffic(self):
        for a in (19000, 21000):
            self.assertEqual(rd.perturbation(a, 20000)["verdict"], "PASS")
        self.assertEqual(rd.perturbation(21001, 20000)["verdict"], "REJECT")
        self.assertEqual(rd.perturbation(12287, 20000)["verdict"], "UNRESOLVED")
        self.assertEqual(rd.perturbation(20000, 20000, True)["verdict"], "UNRESOLVED")
        self.assertEqual(rd.perturbation(12288, 12288)["verdict"], "PASS")
        self.assertFalse(rd.perturbation(21000, 19000)["disjoint"])
        self.assertTrue(rd.perturbation(21001, 19000)["disjoint"])
        for a, b in ((0, 1), (1, 0)):
            self.assertIsNone(rd.perturbation(a, b)["ratio"])
            self.assertEqual(rd.perturbation(a, b)["verdict"], "UNDEFINED")
        self.assertEqual(rd.combine(["UNDEFINED", "REJECT"]), "REJECT")

    @unittest.skipUnless(os.getenv("COMPACT_LOG"), "requires compact fake log")
    def test_marker_replay(self):
        path = os.environ["COMPACT_LOG"]
        runs = (r for r in rd.rows(path) if r["record"] == "run")
        warm = {r["mode"]: r for r in (next(runs), next(runs), next(runs))}
        audit = rd.Audit([r for r in rd.rows(path) if r["record"] in ("header", "counter")])
        audit.compact = True
        rows = list(rd.itertools.islice(rd.rows(path + ".calls"), 7536))
        matched = {}
        coverage = rd.defaultdict(lambda: [0, 0, 0, 0, 0, rd.zero(), rd.zero()])
        rd.calls(audit, iter(rows), warm["M"], matched, coverage)
        for field in ("digest", "count", "depth", "reset"):
            c = copy.deepcopy(warm["C"])
            if field == "digest":
                c["identity"]["digest"] += "0"
            elif field == "count":
                c["identity"]["counts"][0][3] += 1
                c["identity"]["counts"][1][3] -= 1
            elif field == "depth":
                c["identity"]["max_depth"] += 1
            else:
                c["counts_zeroed_before_timing"] = False
            with self.subTest(field=field), self.assertRaises(ValueError):
                rd.compact_identity(c, matched.copy())
        rd.compact_identity(warm["C"], matched)
        self.assertFalse(matched)
        rows[0][5:7], rows[1][5:7] = rows[1][5:7], rows[0][5:7]
        with self.assertRaisesRegex(ValueError, "unexpected compact entry order"):
            rd.calls(audit, iter(rows), warm["M"], {}, coverage)


class Scoring(unittest.TestCase):
    def test_r2_signed(self):
        raw = rd.sub([7, 8, 9, 6], [5, 3, 8, 3])
        self.assertEqual(rd.directions(raw, "R2"), [-7, 3, -4])
        self.assertEqual(rd.directions([0, 2**64-1, 0, 0], "R2")[0], 2-2**65)
        with self.assertRaisesRegex(ValueError, "underflow"):
            rd.sub(raw, [3, 0, 0, 0])

    def test_nested_r2(self):
        class Audit:
            event_set = "R2"
            series = "primary"
            times = rd.defaultdict(list)

            def core(self, snapshot, kind, call):
                return snapshot[2:]

        def endpoint(t, raw):
            return [t, t+3, t+4, t+5, t+1, t+2, [t+1, t+2, *raw]]

        def replay(parent):
            rows = [[0, "task", j, j-1, j, j+1, 4-j, 0, 0, 0, "plan", "op", 0,
                     1, j, True, False, None, endpoint(10*j, rd.zero()),
                     endpoint(30-10*j, raw)] for j, raw in enumerate([parent, [5, 3, 8, 3]])]
            op = dict(pipeline=0, operator=0, plan_node="plan", operator_type="op",
                      timing_counts=[2, 0, 0, 0])
            run = dict(execution=0, mode="R", eligible=2, exits=2, selected=2, task="task",
                       dropped=0, throws=0, foreign=0, outstanding=0, errors=0, operators=[op],
                       d_seed=0, block=0, repeat=0, drain=[0, 40])
            coverage = rd.defaultdict(lambda: [0, 0, 0, 0, 0, rd.zero(), rd.zero()])
            return rd.calls(Audit(), iter(rows), run, {}, coverage)[0]

        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(replay([7, 8, 9, 6]), [7, 8, 9, 6])
            with self.assertRaisesRegex(ValueError, "underflow"):
                replay([4, 8, 9, 6])
        child, parent, _ = map(json.loads, output.getvalue().splitlines())
        self.assertEqual(parent["exclusive"], [-7, 3, -4])
        self.assertEqual([a+b for a,b in zip(parent["exclusive"], child["exclusive"])],
                         parent["inclusive"])

    def test_reviewed_r2_launch(self):
        with tempfile.TemporaryDirectory() as out:
            path = Path(out)/"controls.jsonl"
            summary = Path(out)/"controls.jsonl.summary"
            command = [sys.executable, "-B", rd.__file__, "--verify", "--r2",
                       "controls", path, summary]

            def prepare(raw):
                path.write_bytes(raw)
                digest = hashlib.sha256(raw).hexdigest()
                verdict = dict(record="verdict", mode="controls", source="imc",
                               event_set="R2", evidence="VALID", verdict="REJECT",
                               input_sha256=digest)
                summary.write_text(json.dumps(dict(record="input", suffix="", sha256=digest))
                                   +"\n"+json.dumps(verdict)+"\n")
                return [digest, hashlib.sha256(summary.read_bytes()).hexdigest()]

            def check(ok, hashes):
                result = subprocess.run(command + hashes, capture_output=True)
                self.assertEqual(result.returncode == 0, ok, result.stderr)

            raw = launch_metadata(rd.R2_EVENTS, event_set="R2")
            hashes = prepare(raw)
            check(True, hashes)
            check(False, hashes[:1])
            summary.write_bytes(b" "+summary.read_bytes())
            check(False, hashes)
            prepare(raw)
            path.write_bytes(b" "+raw)
            check(False, hashes)
            check(False, prepare(launch_metadata(rd.EVENTS)))
            check(False, prepare(launch_metadata(rd.EVENTS, event_set="R2")))
            check(False, prepare(launch_metadata(rd.R2_EVENTS)))
            for key in ("config", "config1", "type", "index", "event"):
                records = list(map(json.loads, raw.splitlines()))
                records[2][key] = -1
                check(False, prepare(b"".join(json.dumps(r).encode()+b"\n" for r in records)))

    def test_signed_references(self):
        for a,b,q,status in [(-1,-1,1.0,"UNRESOLVED"), (2,-1,-2.0,"UNRESOLVED"),
                             (-1,0,None,"UNDEFINED"), (-1,12288,-1/12288,"REJECT")]:
            with self.subTest(numerator=a, reference=b):
                g = rd.gate(a,b,12)
                self.assertEqual((g["numerator"],g["reference"],g["ratio"]), (a,b,q))
                self.assertEqual(g["negative_reference"], b < 0)
                self.assertFalse(g["low_resolution"])
                self.assertEqual(g["verdict"], status)
                self.assertEqual(g["signed"], (a-b)/12)
                self.assertEqual(g["absolute"], abs(a-b)/12)
                self.assertEqual(g["signed_bytes"], 64*(a-b)/12)

    def test_negative_reference_bootstrap(self):
        # Even a perfect descriptive interval cannot resolve the negative block.
        gates = [rd.gate(-1,-1,12)] + [rd.gate(12288,12288,12)]*5
        for series,source in [("primary","E"), ("secondary","selected_raw"),
                              ("secondary","weighted")]:
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                result = rd.score(series, {("read",source+"/thread"): gates}, r2=True)
            interval = json.loads(output.getvalue())
            self.assertEqual(interval["interval"], [1.0,1.0])
            self.assertEqual(interval["would_be"], "UNRESOLVED")
            self.assertEqual(result["read"], "UNRESOLVED")

    def test_thresholds(self):
        for a,b,verdict in [(0,0,"UNDEFINED"),(0,1023,"UNRESOLVED"),(1023,1023,"UNRESOLVED"),
                            (0,1024,"REJECT"),(1024,1024,"PASS"),(1050,1000,"UNRESOLVED"),
                            (9500,10000,"PASS"),(10501,10000,"REJECT")]:
            g=rd.gate(a,b)
            self.assertEqual(g["verdict"],verdict)
            self.assertEqual(g["ratio"],a/b if b else None)
        self.assertEqual(rd.combine(["UNRESOLVED","REJECT","UNDEFINED"]),"REJECT")
        self.assertFalse(rd.latency_miss(1000))
        self.assertTrue(rd.latency_miss(1001))
        self.assertEqual(rd.stats(range(1,101)),dict(n=100,p50=50.5,p95=95,p99=99,maximum=100))

    def test_launch_verifier(self):
        with tempfile.TemporaryDirectory() as out:
            path = Path(out)/"controls.jsonl"
            summary = Path(out)/"controls.jsonl.summary"
            raw = launch_metadata(rd.EVENTS)
            path.write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            cmd = [sys.executable, "-B", rd.__file__, "--verify", "controls", path, summary]
            def check(ok, *args):
                result = subprocess.run(cmd + list(args), capture_output=True)
                self.assertEqual(result.returncode == 0, ok, result.stderr)
            check(False)  # Missing summary.
            prefix = json.dumps(dict(record="input",suffix="",sha256=digest))+"\n"
            verdict = dict(record="verdict",mode="controls",source="imc",
                           evidence="VALID",verdict="REJECT",input_sha256=digest)
            def write(**changes):
                summary.write_text(prefix+json.dumps({**verdict,**changes})+"\n")
            for status in ("REJECT","UNRESOLVED","PASS"):
                write(verdict=status)
                check(True)
                check(True, digest)
            check(False, "0"*64)
            for edit in (dict(mode="screen"), dict(evidence="INVALID"), dict(source="fake"),
                         dict(record="arm"), dict(verdict="INVALID"), dict(input_sha256="")):
                write(**edit)
                check(False)
            write()
            good = summary.read_text()
            for text in (prefix, good[:-1], good+"{}\n", good+"{", ""):
                summary.write_text(text)
                check(False)
            write()
            path.write_bytes(raw+b"{}\n")
            check(False, digest)
            path.unlink()
            check(False)

    def test_bootstrap(self):
        self.assertEqual(rd.interval([1]*6),[1,1])
        self.assertEqual(rd.interval([1,2,3,4,5,6]),[1.5,5.5])
        self.assertIsNone(rd.interval([1]*5+[None]))

    @unittest.skipUnless(CATALOG.exists(),"pass RDPMC_EVENTS for Intel catalog")
    def test_catalog(self):
        data=json.loads(CATALOG.read_bytes())
        self.assertEqual(data["Header"]["Version"],"1.21")
        events={e["EventName"]:e for e in data["Events"]}
        for name,config,mask in rd.EVENTS + rd.R2_EVENTS:
            e=events[name]
            self.assertIn(config&255,[int(x,16) for x in e["EventCode"].split(",")])
            self.assertEqual(config>>8,int(e["UMask"],16))
            self.assertEqual(mask,int(e["MSRValue"],16))


@unittest.skipUnless(LOGS,"requires fake cell logs")
class Replay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.path=Path(LOGS)/"controls.jsonl"
        cls.records=list(rd.rows(cls.path))

    def test_valid_reject_returns_zero(self):
        script=Path(rd.__file__).resolve()
        result=subprocess.run(["bash","-c",'set -euo pipefail; "$1" -B "$2" controls "$3"',
                               "runner",sys.executable,script,self.path],check=True,capture_output=True)
        verdict=json.loads(result.stdout.splitlines()[-1])
        self.assertEqual(verdict["targets"],"REJECT")
        self.assertEqual(verdict["evidence"],"VALID")

    def test_cli_rejects_incomplete_evidence(self):
        with tempfile.TemporaryDirectory() as out:
            path = Path(out)/"controls.jsonl"
            raw = self.path.read_bytes()
            packet = next(r for r in self.records if r["record"] == "check")
            bad = copy.deepcopy(packet)
            bad["packet"][8] = 0
            def encode(r):
                return json.dumps(r, separators=(",", ":")).encode()
            wrong_id = raw.replace(encode(packet), encode(bad), 1)
            self.assertNotEqual(wrong_id, raw)
            for data in (None, b"{malformed}\n", raw[:-1], raw[:len(raw)//2], wrong_id,
                         raw.replace(b'"design":"controls"', b'"design":"rdpmc"', 1)):
                if data is not None:
                    path.write_bytes(data)
                result = subprocess.run([sys.executable, "-B", rd.__file__, "controls", path],
                                        capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(json.loads(result.stdout.splitlines()[-1])["evidence"], "INVALID")
                if data is not None:
                    self.assertEqual(path.read_bytes(), data)

    def test_live_metadata(self):
        for mode in ("controls", "screen"):
            records = [dict(r) for r in rd.rows(Path(LOGS)/(mode+".jsonl"))
                       if r["record"] in ("header", "counter")]
            header = next(r for r in records if r["record"] == "header")
            header["source"] = "imc"
            with self.assertRaises(ValueError):
                rd.Audit(records)
            if mode == "controls":
                header["store_bits"] = 512
            with self.assertRaisesRegex(ValueError, "PMU"):
                rd.Audit(records)
            boxes = [r for r in records if "group" in r]
            for c in boxes:
                c["type"] = 100 + c["group"]
            rd.Audit(records)
            if mode == "controls":
                header["store_bits"] = 256
                with self.assertRaisesRegex(ValueError, "store width"):
                    rd.Audit(records)
                header["store_bits"] = 512
            boxes[0]["pmu"] = boxes[-1]["pmu"]
            with self.assertRaisesRegex(ValueError, "PMU"):
                rd.Audit(records)
            boxes[0]["pmu"] = "uncore_imc_0"
            boxes[0]["type"] += 1
            with self.assertRaisesRegex(ValueError, "PMU"):
                rd.Audit(records)
            for c in boxes:
                c["type"] = 100
            with self.assertRaisesRegex(ValueError, "duplicate PMU"):
                rd.Audit(records)

    def test_duration_and_box_edits(self):
        run = next(r for r in rd.rows(Path(LOGS)/"screen.jsonl") if r["record"] == "run")
        rd.Audit(self.records).window(run)
        for field in ("inner_wall_ns", "primary_wall_ns", "primary_end_ns", "inner_start_ns"):
            with self.assertRaisesRegex(ValueError, "duration"):
                rd.Audit(self.records).window(dict(run, **{field:run[field]+1}))
        run["imc"]["boxes"][0]["group"] = 1
        with self.assertRaisesRegex(ValueError, "box identity"):
            rd.Audit(self.records).window(run)

    def test_packets(self):
        r=next(x for x in self.records if x["record"]=="check")
        for i in (2,5,7,8):
            bad=copy.deepcopy(r)
            bad["packet"][i]=0
            with self.assertRaises(ValueError):
                rd.Audit(self.records).check(bad,"calibration_before",0)
        for i in (0,1,2,3,4,5,7,8,9,10,11):
            bad=copy.deepcopy(r)
            bad["a"][3][i]=[0,1,0,False,0,5,0,2,0,0,8,"bad"][i]
            with self.assertRaises(ValueError):
                rd.Audit(self.records).check(bad,"calibration_before",0)
        bad=self.records[:]
        bad[1]=dict(bad[1],config1=-1)
        with self.assertRaises(ValueError):
            rd.Audit(bad)

    def test_store_and_stop(self):
        with tempfile.TemporaryDirectory() as out:
            path=Path(out)/"partial.jsonl"
            for reason in ("nt8","short"):
                with path.open("w") as f:
                    for r in self.records:
                        if r.get("pattern")=="nt8" and r["record"]=="control":
                            if reason=="short":
                                break
                            r=dict(r,matched=0)
                        print(json.dumps(r),file=f)
                buf=io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rd.main("controls",str(path))
                self.assertEqual(json.loads(buf.getvalue().splitlines()[-1])["evidence"],"INVALID")

    def test_draws_from_first_marker_trace(self):
        path=str(Path(LOGS)/"screen.jsonl")
        runs=[r for r in rd.rows(path) if r["record"]=="run"]
        it=rd.rows(path+".calls")
        keys=[(r[9],r[12],r[13],r[14]) for r in (next(it) for _ in range(runs[1]["eligible"]))]
        strata={x[:3] for x in keys}
        self.assertEqual(len(strata),71)
        self.assertEqual(len(keys),7536)
        missed=[]
        for block in range(6):
            selected=set()
            for r in runs:
                if r["mode"]=="S" and r["block"]==block:
                    seed=rd.seeds(r["execution"])[1]
                    selected.update(x[:3] for x in keys if rd.draw(seed,x[:3],x[3])<1<<58)
            missed.append(len(strata-selected))
        self.assertEqual(missed,[27,31,32,33,30,34])




class Selective(unittest.TestCase):
    def test_endpoints(self):
        for endpoint in ("entry", "exit"):
            with self.subTest(endpoint=endpoint):
                bins = [0] * 26
                bins[19], bins[25] = 110482, 110
                self.assertEqual(c60.quantile(bins), (110482, 19))
                self.assertEqual(c60.gate(bins), "PASS")
                bins[19] -= 1
                self.assertEqual(c60.gate(bins), "UNRESOLVED")
                bins[20] += 1
                self.assertEqual(c60.quantile(bins), (110482, 20))
                self.assertEqual(c60.gate(bins), "FAIL")
                self.assertEqual(
                    [c60.bisect_left(c60.EDGES, x) for x in (999, 1000, 1001, 8001)],
                    [19, 19, 20, 25],
                )

    def test_wall(self):
        orders = list(map("".join, c60.itertools.permutations("GCDT"))) * 2
        diag = lambda x, y, regime=False: c60.diagnostics(x, y, regime=regime)
        self.assertEqual(diag([0] * 48, orders)["score"], "PASS")
        self.assertEqual(diag([0.04] * 48, orders)["score"], "FAIL")
        for x in (
            [0] * 47,
            [0] * 24 + [0.01] * 24,
            [0, 0.001] * 24,
            [0.001] + [0] * 47,
            [0.02 * ("TD" in s) for s in orders],
            [0.02 * (s.index("D") < s.index("G")) for s in orders],
            [0.02 * (s[0] == "D") for s in orders],
        ):
            self.assertEqual(diag(x, orders)["score"], "UNRESOLVED")
        self.assertTrue(diag([0] * 48, orders, regime=True)["hold"])

    def test_hold_preserves_failure(self):
        orders = list(map("".join, c60.itertools.permutations("GCDT"))) * 2
        for logs, regime, reason, score in [
            ([0.04] * 47 + [0.041], False, "undefined lag", "FAIL"),
            ([0.04] * 48, True, "regime", "FAIL"),
            ([0] * 48, True, "regime", "UNRESOLVED"),
            ([0] * 47 + [0.001], False, "undefined lag", "UNRESOLVED"),
        ]:
            result = c60.diagnostics(logs, orders, regime=regime)
            self.assertEqual(result["score"], score)
            self.assertIn(reason, result["reasons"])
            self.assertEqual(len(result["limits"]), 2)
            self.assertTrue(
                all(x is not None for x in result["cycle_order_TD_position"])
            )
            if logs[-1] == 0.041:
                self.assertAlmostEqual(result["limits"][0], 1.04079607, places=8)
        with self.assertRaises(TypeError):
            c60.diagnostics([0] * 48, orders)

    def test_weighted_sensitivity(self):
        groups = {0: range(7535), 1: range(1)}
        for j in (7, 38):
            rows = {0: [0] * 69, 1: [0] * 69}
            for key, idx in enumerate((0, 25)):
                rows[key][j] = rows[key][j + 5 + idx] = 1
            result = c60.weighted_cdf(groups, rows, j)
            self.assertEqual(result["cdf"], [7535 / 7536] * 25 + [1.0])
            self.assertEqual(result["F1000"], 7535 / 7536)
            self.assertEqual(result["p999_index"], 0)
            self.assertEqual(c60.quantile([1] + [0] * 24 + [1])[1], 25)

    def test_review(self):
        def at(i):
            bins = [0] * 26
            bins[i] = 2304
            return bins

        good = [at(19)] * 48
        self.assertFalse(c60.twin(good, [at(18)] * 48)["review"])
        for other in ([at(17)] * 48, [at(20)] * 48):
            self.assertTrue(c60.twin(good, other)["review"])
            self.assertEqual(c60.decision("PASS", ["PASS"] * 2, [True]), "UNRESOLVED")
        self.assertEqual(c60.decision("PASS", ["FAIL", "PASS"], [False]), "FAIL")

    @unittest.skipUnless(os.getenv("C60_DIR"), "Set C60_DIR for frozen vectors")
    def test_policy(self):
        root = Path(os.environ["C60_DIR"])
        p = c60.Policy(root)
        self.assertEqual(len(p.lookup), 7536)
        self.assertEqual(len(p.keys), 71)
        self.assertEqual(len(p.groups), 80)
        for b, r in ((-1, 0), (0, 0), (47, 7)):
            self.assertEqual(sum(p.lookup[k][-1] for k in p.select(b, r)), 38)
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "ordinal-map.csv").write_bytes(
                (root / "ordinal-map.csv").read_bytes()
            )
            (tmp / "vectors.csv").write_bytes((root / "vectors.csv").read_bytes()[:-1])
            with self.assertRaisesRegex(ValueError, "vectors"):
                c60.Policy(tmp)

    @unittest.skipUnless(os.getenv("C60_LOG"), "Set C60_LOG for corruption tests")
    def test_corruption(self):
        path = Path(os.environ["C60_LOG"])
        policy = c60.Policy(Path(os.environ["C60_DIR"]))
        records = list(map(json.loads, path.read_text().splitlines()))
        task = next(r for r in records if r.get("mode") == "T")
        with open(str(path) + ".bin", "rb") as f:
            f.seek(16 * 93120)  # warm C and D
            raw = f.read(93120)
            trace = f.read(7536 * 88 + 576 * 352)
        _, rows = c60.decode(raw, task, policy)
        for data in (raw[:-1], raw[:-1] + bytes([raw[-1] ^ 1])):
            with self.assertRaisesRegex(ValueError, "receipt"):
                c60.decode(data, task, policy)
        with self.assertRaisesRegex(ValueError, "receipt"):
            c60.decode(raw, dict(task, hash="0" * 64), policy)
        chosen = policy.select(-1, 0)
        for offset, reason in (
            (32, "selection"),
            (7536 * 88 + 9, "bounds"),
            (7536 * 88 + 56, "slot"),
            (7536 * 88 + 88, "slot"),
        ):
            edited = bytearray(trace)
            edited[offset] ^= 128
            with self.assertRaisesRegex(ValueError, reason):
                c60.trace(io.BytesIO(edited), policy, chosen, rows, [], task)
        edited = bytearray(trace)
        edited[40:48] = (1).to_bytes(8, "little")
        for clock in ("script", "rehearsal"):
            with self.assertRaisesRegex(ValueError, "callback"):
                c60.trace(
                    io.BytesIO(edited),
                    policy,
                    chosen,
                    rows,
                    [],
                    dict(task, clock=clock),
                )
        records[0]["block_orders"][1] = "GCDT"
        with self.assertRaisesRegex(ValueError, "header"):
            c60.audit_cell(records, policy)

    @unittest.skipUnless(os.getenv("C60_LOG"), "Set C60_LOG for timing mutations")
    def test_timing_integrity(self):
        path = Path(os.environ["C60_LOG"])
        records = list(map(json.loads, path.read_text().splitlines()))
        tasks = [r for r in records if r["record"] == "c60"]
        d = next(r for r in tasks if r["mode"] == "D")
        for change, reason in [
            (dict(after=[1, 2, *d["after"][2:]]), "packet"),
            (
                dict(raw_end=d["before"][0], wall=d["before"][0] - d["raw_begin"]),
                "packet",
            ),
            (dict(thread_cpu=[0, 1]), "CPU"),
            (dict(process_cpu=[10, 3]), "CPU"),
            (dict(process_faults=[-1, 0]), "faults"),
        ]:
            with (
                self.subTest(reason=reason),
                self.assertRaisesRegex(ValueError, reason),
            ):
                c60.audit_task(dict(d, **change), "D", 0)
        missing = d.copy()
        del missing["thread_faults"]
        with self.assertRaisesRegex(ValueError, "faults"):
            c60.audit_task(missing, "D", 0)
        with self.assertRaisesRegex(ValueError, "RAW wall"):
            c60.audit_task(d, "D", d["raw_end"])
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "edited"
            Path(str(log) + ".bin").symlink_to(Path(str(path) + ".bin").resolve())

            def reject(reason):
                log.write_text("".join(json.dumps(r) + "\n" for r in records))
                with self.assertRaisesRegex(ValueError, reason):
                    c60.replay(log, Path(os.environ["C60_DIR"]), regime=False)

            records.insert(-1, {"record": "c60_invalid"})
            reject("c60_invalid")
            records.pop(-2)
            for t in tasks:
                t["clock"] = "rehearsal"
            reject("header clock")
            g = {
                (r["block"], r["repeat"]): r["wall"] for r in tasks if r["mode"] == "G"
            }
            for t in tasks:
                t["clock"] = "script"
                if t["block"] >= 0 and t["mode"] == "D":
                    t["wall"] = g[t["block"], t["repeat"]]
            reject("RAW wall")

    @unittest.skipUnless(
        os.getenv("C60_FAULT_DIR"), "Set C60_FAULT_DIR for injected failure archives"
    )
    def test_missing_sink(self):
        path = Path(os.environ["C60_FAULT_DIR"]) / "setup"
        records = list(map(json.loads, path.read_text().splitlines()))
        (bad,) = [r for r in records if r["record"] == "c60_invalid"]
        self.assertEqual(
            (bad["task"], bad["stage"], bad["completed"], bad["archive"]),
            (25, "setup", 24, "absent"),
        )
        for field in ("sequence", "issued", "trace_count", "packet_count", "bytes"):
            self.assertEqual(bad[field], 0)
        self.assertIsNone(bad["before"])
        self.assertIsNone(bad["after"])
        self.assertFalse(Path(str(path) + ".failed.bin").exists())
        self.assertEqual(Path(str(path) + ".bin").stat().st_size, 16 * 93120)
        self.assertEqual(
            [r["status"] for r in records if r["record"] == "failure"], ["INVALID"]
        )

    @unittest.skipUnless(
        os.getenv("C60_FAULT_DIR"), "Set C60_FAULT_DIR for injected failure archives"
    )
    def test_failed_prefix(self):
        for stage in ("drain", "ownership", "final_group", "result", "archive"):
            with self.subTest(stage=stage):
                path = Path(os.environ["C60_FAULT_DIR"]) / stage
                records = list(map(json.loads, path.read_text().splitlines()))
                self.assertEqual(
                    [r["task"] for r in records if r["record"] == "c60"],
                    list(range(1, 25)),
                )
                (bad,) = [r for r in records if r["record"] == "c60_invalid"]
                self.assertEqual(
                    (bad["task"], bad["stage"], bad["completed"], bad["archive"]),
                    (25, stage, 24, "sidecar"),
                )
                self.assertEqual(bad["issued"], bad["packet_count"])
                self.assertEqual(bad["sequence"], bad["trace_count"])
                self.assertGreater(bad["trace_count"], 0)
                self.assertGreater(bad["packet_count"], 0)
                self.assertEqual(Path(str(path) + ".bin").stat().st_size, 16 * 93120)
                self.assertEqual(
                    Path(str(path) + ".failed.bin").stat().st_size,
                    bad["bytes"] + 88 * bad["trace_count"] + 352 * bad["packet_count"],
                )
                self.assertEqual(
                    [r["status"] for r in records if r["record"] == "failure"],
                    ["INVALID"],
                )

    @unittest.skipUnless(os.getenv("C60_ASM"), "Set C60_ASM for disassembly fixtures")
    def test_asm_mutations(self):
        import check_c60_asm as asm
        import re

        directory = Path(os.environ["C60_ASM"])
        for name, pattern, replacement in [
            ("entry", r"vmovdqu\s+%ymm1,0xc8e8\(%rbx\)", "nop"),
            ("exit", r"movq\s+\$0x0,0xc8c0\(%rbx\)", "nop"),
            ("retry", r"\bjbe\b", "jmp"),
            ("snapshot", r"\bjne\s+[a-f0-9]+ [^\n]+", "nop"),
            (
                "snapshot",
                r"(\bjmp\s+)([a-f0-9]+)(?= <[^\n]*\+0x154>)",
                lambda m: m[1] + format(int(m[2], 16) + 3, "x"),
            ),
            ("entry", r"%r13,0xc8c0\(%rbx\)", "%r12,0xc8c0(%rbx)"),
        ]:
            with self.subTest(name=name, mutation=pattern):
                text = (directory / (name + ".asm")).read_text()
                asm.check_excerpt(name, text)
                changed, n = re.subn(pattern, replacement, text)
                self.assertEqual(n, 1)
                with self.assertRaisesRegex(SystemExit, "UNRESOLVED"):
                    asm.check_excerpt(name, changed)

    @unittest.skipUnless(os.getenv("C60_ASM"), "Set C60_ASM for disassembly fixtures")
    def test_wall_ordering(self):
        import check_c60_asm as asm
        import re

        directory = Path(os.environ["C60_ASM"])
        code = {
            name: (directory / (name + ".asm")).read_text()
            for name in asm.WALL_EXCERPTS
        }
        with contextlib.redirect_stdout(io.StringIO()):
            asm.check_wall(code)
        for name, pattern, replacement in [
            ("sink", r"call\s+[0-9a-f]+ <clock_gettime@plt>", "nop"),
            ("sink", r"\$0xc9,%ecx", "$0x11,%ecx"),
            (
                "runner",
                r"movb\s+\$0x0,-0x80bd8\(%rbp\)(?=\n\s*[0-9a-f]+:\s+movq)",
                "rep stos %rax,%es:(%rdi)",
            ),
        ]:
            with self.subTest(pattern=pattern):
                changed, n = re.subn(pattern, replacement, code[name])
                self.assertEqual(n, 1)
                with self.assertRaisesRegex(SystemExit, "UNRESOLVED"):
                    asm.check_wall({**code, name: changed})

    def test_unrecognized_binary(self):
        import check_c60_asm as asm

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "unreviewed"
            path.write_bytes(b"changed binary")
            with (
                contextlib.redirect_stdout(io.StringIO()),
                self.assertRaisesRegex(SystemExit, "UNRESOLVED"),
            ):
                asm.main(path, directory)

    def test_rank_by_arm(self):
        for index in (0, 1):
            bins = [[0] * 26 for _ in range(2)]
            for b in bins:
                b[19], b[20] = 110482, 110
            bins[index][19] -= 1
            bins[index][20] += 1
            self.assertEqual(c60.gate(bins[index]), "FAIL")
            self.assertEqual(c60.gate(bins[1 - index]), "PASS")


if __name__=="__main__":
    unittest.main()
