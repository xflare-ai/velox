import unittest
from async_overlap import estimate


def sweep(t, r, seq=0, en=None, err=0):
    return t+18, 4, [(t+2*j, t+2*j+1, r, r*2, en or t, en or t, err)
                     for j in range(8)], seq


class Attribution(unittest.TestCase):
    def test_swap(self):
        outputs = []
        for x, y in [(100, 0), (0, 100)]:
            calls = [dict(start=30, end=40), dict(start=40, end=50)]
            result = estimate(calls, [sweep(10, 0), sweep(110, x+y, 1)], 10, 130)
            self.assertTrue(result["conserved"])
            self.assertEqual(result["shared"], 8)
            self.assertEqual(result["gap"], [640, 1280])
            for c in calls:
                self.assertEqual(c["assigned"], [80, 160])
                self.assertTrue(c["unresolved"] and c["uncovered"])
            outputs.append(calls)
        self.assertEqual(*outputs)

    def test_constant_nested(self):
        calls = [dict(start=30, end=80), dict(start=40, end=60)]
        r = estimate(calls, [sweep(t, t, i) for i,t in enumerate((10, 40, 90))], 30, 85)
        self.assertEqual([c["assigned"][0] for c in calls], [240, 160])
        self.assertEqual(r["edge"], [200, 400])
        self.assertTrue(r["conserved"])


    def test_zero(self):
        zero = dict(start=20,end=20)
        parent = dict(start=25,end=40)
        child = dict(parent)
        estimate([zero,parent,child],[],0,50)
        self.assertTrue(zero["indeterminate"] and zero["unresolved"])
        self.assertFalse(parent["indeterminate"] or parent["partial"])
        self.assertEqual(parent["body_ns"],0)
        self.assertEqual(child["body_ns"],15)

    def test_manny(self):
        history = [sweep(110, 10), sweep(270, 210, 1)]
        for a, b, l, r in [(200,300,140,165), (100,200,235,260), (30,10,20,25)]:
            with self.assertRaises(ValueError):
                estimate([dict(start=l,end=r)], history, a, b)
        c = dict(start=50,end=350)
        result = estimate([c], history, 50, 350)
        self.assertEqual(result["missing_box_ns"], 1120)
        self.assertTrue(c["partial"] and c["unresolved"])

    def test_headers(self):
        from summarize_async import guard
        meta = dict(fake=True,reader_cpu=4,ids=[0]*32)
        self.assertTrue(guard(meta,None,4))
        for changes in (dict(fake=False),dict(reader_cpu=5),dict(ids=[0]*31),dict(ids=[0]*33)):
            with self.assertRaises(ValueError):
                guard(dict(meta,**changes),True,4)

    def test_arms(self):
        from summarize_async import design, structure
        runs, arms = design()
        self.assertTrue(structure(runs,arms))
        self.assertEqual((len(runs),len(arms)),(196,20))
        runs[-1]["arm_index"] -= 1
        self.assertFalse(structure(runs,arms))
        runs, arms = design()
        arms[-1]["arm_index"] -= 1
        self.assertFalse(structure(runs,arms))

    def test_run_template(self):
        from summarize_async import design, structure
        for field in ("execution", "repeat", "mode", "block"):
            with self.subTest(field=field):
                runs, arms = design()
                runs[-1][field] = None
                self.assertFalse(structure(runs, arms))

    def test_result_evidence(self):
        import hashlib
        from summarize_async import ScreenResults
        digest = hashlib.sha256(b'["id"]\n' + b'[1]\n' * 38).hexdigest()
        run = dict(execution=0, typed_sha256=digest)
        records = [dict(record="header", columns=["id"]), dict(record="result", **run)]
        records.extend(dict(record="row", execution=0, row=i, values=[1])
                       for i in range(38))
        results = ScreenResults(records)
        self.assertFalse(results.valid)  # Only one execution in this fixture.
        self.assertTrue(results.matches(run))
        self.assertFalse(results.matches(dict(run, typed_sha256="wrong")))
        records[1]["typed_sha256"] = "wrong"
        self.assertFalse(ScreenResults(records).matches(run))
        records[1]["typed_sha256"] = digest
        records[-1]["values"] = [2]
        self.assertFalse(ScreenResults(records).matches(run))

    def test_tail_mutation(self):
        from summarize_async import identities, differences
        calls = [dict(pipeline=1,op=2,method=0,plan="17",ordinal=i) for i in range(3)]
        m = identities(calls)
        f = identities(calls[:-1])
        self.assertEqual(differences(m,f),[(2,m[2],None)])
        self.assertEqual(differences(m,m),[])

    def test_marker_pair_order(self):
        from summarize_async import match_markers
        marker = dict(pipeline=1, op=2, method=0, plan="17", ordinal=3)
        for order in ("MF", "FM", "MM"):
            with self.subTest(order=order):
                pending = {}
                first, last = [
                    match_markers(pending, dict(mode=mode, block=-1, repeat=0),
                                  [marker] if mode == "M" else [])
                    for mode in order
                ]
                self.assertIsNone(first)
                self.assertFalse(last["matched"])
                expected = [] if order == "MM" else [(0, (1, 2, 0, "17", 3), None)]
                self.assertEqual(last["differences"], expected)
                self.assertEqual(pending, {})

    def test_invalid_pair(self):
        from summarize_async import comparisons
        arm = dict(primary_wall_ns=1,inner_wall_ns=1,thread_cpu_ns=1,
                   process_cpu_ns=1,boundary=[100,100,200],boundary_per_s=[1,1,2],
                   assigned=[99,98])
        arms = dict.fromkeys("BMPF",arm)
        self.assertTrue(comparisons(arms,True)["total"]["in_band"])
        invalid = comparisons(arms,False)["total"]
        self.assertIsNone(invalid["in_band"])
        self.assertIsNone(invalid["boundary_in_band"])
        self.assertEqual(invalid["abs_error"],3/12)

    def test_publication_tie(self):
        for offset in (-1,0,1):
            c = dict(start=5,end=50)
            s = sweep(10,10)
            estimate([c],[(50+offset,*s[1:])],0,80)
            self.assertEqual(c["reconstructed"][1]["ambiguous_tie"],offset==0)
            self.assertEqual(c["updates"],int(offset<0))

    def test_nested_incidences(self):
        calls = [dict(start=0,end=50),dict(start=5,end=40)]
        estimate(calls,[sweep(10,1)],0,50)
        self.assertEqual(sum(c["updates"] for c in calls),2)

    def test_threshold(self):
        from summarize_async import score, qualification
        a,b = sweep(10,0),sweep(100,10,1)
        self.assertTrue(score(a,b,[0,1,50,51,1050],True)["met"])
        self.assertFalse(score(a,b,[0,1,50,51,1051],True)["met"])
        stats = dict(usable={"99":1000},span={"99":1000})
        verdicts = [qualification(n,2500,stats) for n in [2500]*5+[2499]]
        self.assertTrue(all(v[0] for v in verdicts))
        self.assertFalse(all(v[1] for v in verdicts))

    def test_fresh(self):
        from summarize_async import score
        before = sweep(10,0)
        after = sweep(100,1,1)
        for valid, req, observed, expected in [(True,50,140,True),
                (False,50,140,False), (True,100,140,False), (True,50,1200,False)]:
            r = score(before,after,[0,1,req,105,observed],valid)
            self.assertEqual(r["met"],expected)

    def test_losses(self):
        a = sweep(110,10,0,7)
        for h in ([], [a], [a,sweep(270,20,2)], [a,sweep(270,20,1,7)],
                  [a,sweep(270,9,1)], [a,sweep(270,20,1,err=5),sweep(350,30,2)]):
            c = dict(start=50,end=350)
            r = estimate([c],h,50,350)
            self.assertEqual(r["bins"],0)
            self.assertTrue(c["partial"] and c["unresolved"])
            self.assertEqual(c["assigned"],[0,0])
        self.assertEqual(estimate([], [a,sweep(270,10,1)], 50,350)["bins"],1)

    def test_overlap_and_delay(self):
        with self.assertRaises(ValueError):
            estimate([dict(start=10,end=30),dict(start=20,end=40)],[],0,50)
        s = sweep(10, 10)
        c = dict(start=15,end=50)
        estimate([c],[(70,*s[1:])],0,80)
        self.assertTrue(c["no_new"])
        self.assertEqual([c[k] for k in ("physical","publications","updates","complete")],
                         [1,0,0,0])
        bad = dict(start=5,end=50)
        r = estimate([bad],[sweep(10,9,err=5)],0,80)
        self.assertTrue(bad["no_new"])
        self.assertEqual((bad["physical"],bad["publications"],bad["updates"]),(1,1,0))
        self.assertEqual(r["ages"],[])


if __name__ == "__main__":
    unittest.main()
