"""Reconstruct pilot acquisitions and exclusive marked estimates after shutdown."""
import hashlib
import json
import sys
from collections import Counter, defaultdict
from itertools import groupby, zip_longest
from math import ceil

from async_overlap import estimate, validate


def emit(obj, file=None):
    print(json.dumps(obj, separators=(",", ":"), allow_nan=False), file=file)


def ratio(a, b):
    return a/b if b else None


def stats(values):
    v = sorted(values)
    return dict(n=len(v), **{str(p): v[ceil(p*len(v)/100)-1] if v else None
                             for p in (50, 95, 99, 100)})


def sweeps(path):
    with open(path+".sweeps") as f:
        for line in f:
            v = list(map(int, line.split(",")))
            if len(v) != 60:
                raise ValueError("short sweep row")
            yield v[0], (v[2], v[3], [v[i:i+7] for i in range(4,60,7)], v[1])


def timing(row):
    p, _, boxes, _ = row
    a, b = boxes[0], boxes[-1]
    return dict(span=b[1]-a[0], lag=p-b[1],
                skew=(b[0]+b[1]-a[0]-a[1])/2)


def score(prev, row, times, eligible):
    trial, seq, begin, post, observed = times
    p, cpu, boxes, actual = row
    first, last = boxes[0][0], boxes[-1][1]
    violations = sum(b[0] <= begin for b in boxes)
    valid = (eligible and actual == seq and not violations and
             prev[0] <= begin <= post <= observed and p <= observed)
    ns = dict(**timing(row), period=first-prev[2][0][0], callback=post-begin,
              wait=observed-post, usable=observed-begin, completion=last-begin,
              publication_to_observed=observed-p)
    return dict(trial=trial, seq=seq, valid=valid, violations=violations,
                span_miss=ns["span"] > 1000, usable_miss=ns["usable"] > 1000,
                met=valid and max(ns["usable"],ns["span"]) <= 1000, ns=ns,
                cpu=cpu, begin=begin, post_store=post, observed=observed,
                publication=p, first=first, last=last,
                delta=[[b[k]-a[k] for k in range(2,6)]
                       for a,b in zip(prev[2],boxes)])


def qualification(hits, valid, summary):
    service = valid == 2500 and hits >= .99*valid and all(
        summary[k]["99"] <= 1000 for k in ("usable","span"))
    return service, valid == hits == 2500


def guard(meta, source, cpu):
    if type(meta["fake"]) is not bool or (source is not None and meta["fake"] != source):
        raise ValueError("inconsistent freshness source")
    if meta["reader_cpu"] != cpu:
        raise ValueError("unexpected reader CPU")
    if len(meta["ids"]) != 32:
        raise ValueError("expected 32 ID slots")
    return meta["fake"]


def fresh(path, cpu=4):
    source = None
    it = iter(sweeps(path))
    passed = hard = True
    with open(path) as f, open(path+".acquisitions","w") as out:
        for t in range(6):
            meta = json.loads(next(f))
            source = guard(meta,source,cpu)
            ids = [v for i,v in enumerate(meta["ids"]) if i%4 < 2]
            ok = (meta["trial"] == t and meta["placement"] and
                  meta["request_cpu"] == 2 and meta["box_cpu"] == 0 and
                  meta["read_format"] == 15 and meta["configs"] == [0x100000424,0x100001025] and
                  (meta["fake"] or len(set(ids)) == 16 and min(ids) > 0))
            rows = []
            for j in range(2501):
                owner, s = next(it)
                if owner != t:
                    raise ValueError("trial mismatch")
                rows.append(s)
            health, eligible = validate(rows, meta["reader_cpu"])
            measures = defaultdict(list)
            hits = valid = violations = 0
            for j in range(1,2501):
                req = json.loads(next(f))
                r = score(rows[j-1], rows[j], req, ok and eligible[j] and
                          rows[j][3] == j and req[:2] == [t,j])
                emit(r,out)
                if not r["met"]:
                    emit(dict(record="miss", **r))
                hits += r["met"]
                valid += r["valid"]
                violations += r["violations"]
                for name, v in r["ns"].items():
                    measures[name].append(v)
            summary = {k:stats(v) for k,v in measures.items()}
            service, ceiling = qualification(hits,valid,summary)
            passed &= service
            hard &= ceiling
            emit(dict(trial=t, met=hits, valid=valid, violations=violations,
                      service=service, hard=hits==2500, ns=summary))
        if next(it,None) or f.read().strip():
            raise ValueError("extra data")
    emit(dict(record="fresh", fake=source, service=passed, hard=hard,
              diagnostic=source or not hard))


def markers(path):
    with open(path+".markers") as f:
        for line in f:
            e, i, start, end, pipeline, op, method, plan, ordinal, threw = json.loads(line)
            yield e, dict(index=i, start=start, end=end, pipeline=pipeline, op=op,
                          method=method, plan=plan, ordinal=ordinal, threw=threw)


def batch(it, owner):
    key, rows = next(it)
    if key != owner:
        raise ValueError(f"sidecar execution {key} expected {owner}")
    return [row for _,row in rows]


def plus_total(v):
    return [*v, sum(v)]


def events(window):
    return plus_total([window["read_count"], window["write_count"]])


def execute(run, history, calls, cpu, detail):
    mode = run["mode"]
    start, end = run["drain"]
    poll, mark = mode in "PF", mode in "MF"
    win = run["b2cmi"]
    a, b = win["start"]["end_ns"], run["imc"]["finish"]["begin_ns"]
    valid = (run["valid"] and run["execution_mode"] == "Serial" and
             run["reference_check"] == "match" and run["rows_written"] and
             run["result_rows"] == 38 and not run["spilled_bytes"] and
             all(run[f]["valid"] for f in ("imc","b2cmi")) and
             all(run["placement_"+side]["affinity"] == [2] for side in ("before","after"))
             and a <= start < end <= b and not run["dropped_markers"]
             and not run.get("dropped_sweeps") and len(calls) == run["markers"]
             and len(history) == run.get("sweeps",0) and (not mark or len(calls)>0))
    counts = Counter()
    for i, c in enumerate(calls):
        key = (c["pipeline"], c["op"], c["method"], c["plan"])
        valid &= i == c["index"] and counts[key] == c["ordinal"] and not c["threw"]
        counts[key] += 1
    try:
        result = estimate(calls, history, start, end, cpu, poll)
    except ValueError as error:
        result = estimate([], [], start, end, cpu, poll)
        result["error"] = str(error)
        valid = False
        calls = []
    valid &= (not result["bad_sequences"] and not result["lost_sequences"]
              and result["conserved"] and (not poll or result["bins"] > 0))
    ns = dict(ages=result.pop("ages"), oldest=result.pop("oldest"),
              spans=[], periods=[], skew=[], publication_lag=[])
    same = 0
    for i, row in enumerate(history):
        t = timing(row)
        ns["spans"].append(t["span"])
        ns["skew"].append(t["skew"])
        ns["publication_lag"].append(t["lag"])
        if i:
            prev = history[i-1][2]
            ns["periods"].append(row[2][0][0]-prev[0][0])
            same += all(x[2:4] == y[2:4] for x,y in zip(prev,row[2]))
    if history:
        first, last = history[0][2][0][0], history[-1][0]
        valid &= (a <= first and end <= run["stop_request"] <= run["quiescent"]
                  <= run["handoff"] <= b and last == run["last_publication"]
                  and last <= run["quiescent"])
        result.update(first_gap=first-a, last_gap=b-last,
                      handoff_ns=run["handoff"]-run["stop_request"],
                      before_drain=first-start, after_drain=last-end)
    for i, c in enumerate(calls):
        c["next"] = i+1 if i+1 < len(calls) else None
        emit([run["execution"], c],detail)
    body = sum(c["body_ns"] for c in calls)
    result.update(calls=len(calls), same_values=same, body_ns=body,
                  complete=sum(c["complete"]>0 for c in calls),
                  physical_call_incidences=sum(c["physical"] for c in calls),
                  publication_call_incidences=sum(c["publications"] for c in calls),
                  usable_call_incidences=sum(c["updates"] for c in calls),
                  indeterminate=sum(c["indeterminate"] for c in calls),
                  no_new=sum(c["no_new"] for c in calls),
                  uncovered=sum(c["uncovered"] for c in calls),
                  partial=sum(c["partial"] for c in calls),
                  covered_box_ns=sum(c["covered_box_ns"] for c in calls),
                  duplicated_spans=len(calls)-len({(c["start"],c["end"]) for c in calls}),
                  age_gt_us=sum(x>1000 for x in ns["ages"]),
                  retries=0, marker_wait_ns=0)
    for k in ("primary_wall_ns","inner_wall_ns","thread_cpu_ns","process_cpu_ns",
              "reader_cpu_ns","dropped_sweeps","dropped_markers","overruns","sweeps"):
        result[k] = run.get(k,0)
    for i, name in enumerate(("minor","major")):
        result[name+"_thread"] = run["thread_faults"][i]
        result[name+"_other_threads"] = run["process_faults"][i]-run["thread_faults"][i]
    result.update(imc=events(run["imc"]), boundary=events(win),
                  boundary_ns=win["finish"]["mid_ns"]-win["start"]["mid_ns"])
    return valid, result, ns


def report(data, ns):
    d = dict(data)
    d["ns"] = {k:stats(v) for k,v in ns.items()}
    d["coverage_count"] = ratio(d["calls"]-d["uncovered"],d["calls"])
    d["coverage_body"] = ratio(d["covered_box_ns"],8*d["body_ns"])
    d["interpolated_fraction"] = [ratio(x,y) for x,y in
                                  zip(d["interpolated"],d["assigned"])]
    d["boundary_per_s"] = [ratio(x*1e9,d["boundary_ns"]) for x in d["boundary"]]
    return d


def comparisons(arms, valid):
    out = {}
    for pair in ("MB","PB","FB","FP","FM"):
        x,y = (arms[k] for k in pair)
        data = {k:ratio(x[k],y[k]) for k in
                ("primary_wall_ns","inner_wall_ns","thread_cpu_ns","process_cpu_ns")}
        for k in ("boundary","boundary_per_s"):
            data[k] = [ratio(a,b) for a,b in zip(x[k],y[k])]
        out[pair] = data
    for name,e,h,f in zip(("read","write","total"),plus_total(arms["F"]["assigned"]),
                          arms["B"]["boundary"],arms["F"]["boundary"]):
        out[name] = dict(E=e,H=h,F=f,E_H=ratio(e,h),bias=(e-h)/12,
                         abs_error=abs(e-h)/12,E_F=ratio(e,f),F_H=ratio(f,h),
                         low_resolution=h/12<1024,
                         in_band=.95*h<=e<=1.05*h if valid and h else None,
                         boundary_in_band=.95*h<=f<=1.05*h if valid and h else None)
    return out


ORDERS = ["MPBF","BMFP","FBPM","PFMB"]


def design():
    runs, arms = [], []
    for b, order in enumerate(["BMPF"]+ORDERS,-1):
        for position, mode in enumerate(order):
            arm = dict(arm_index=len(arms), block=b, mode=mode,
                       phase="warmup" if b<0 else "primary",
                       position=-1 if b<0 else position, order="" if b<0 else order,
                       repeats=1 if b<0 else 12)
            arms.append(dict(arm,first_execution=len(runs)))
            for i in range(arm["repeats"]):
                runs.append(dict(arm,repeat=i,execution=len(runs)))
    return runs, arms


def structure(runs, arms):
    return all(len(actual)==len(expected) and
               all(template.items() <= row.items() for row,template in zip(actual,expected))
               for actual,expected in zip((runs,arms),design()))


def identities(calls):
    return [(c["pipeline"],c["op"],c["method"],c["plan"],c["ordinal"])
            for c in calls]


def differences(m, f):
    return [(i,x,y) for i,(x,y) in enumerate(zip_longest(m,f)) if x!=y]


def match_markers(pending, run, calls):
    """Pair within a block and repeat. Always report M before F, even for FM."""
    mode = run["mode"]
    if mode not in "MF":
        return None
    key = (run["block"], run["repeat"])
    current = identities(calls)
    if key not in pending:
        pending[key] = (mode, current)
        return None

    other, saved = pending.pop(key)
    m, f = (current, saved) if mode == "M" else (saved, current)
    diff = differences(m, f)
    return dict(record="pair", block=key[0], repeat=key[1],
                matched=not diff and mode != other, differences=diff)


def valid_screen_layout(log, runs):
    header = log[0]
    counter = [r for r in log if r["record"]=="counter"]
    ids = [r["id"] for r in counter]
    idle = [r for r in log if r["record"]=="idle"]
    layout = [(g, config) for g in range(16)
              for config in ([0xcf05,0xcf06,0xf005,0xf006] if g < 8
                             else [0x100000424,0x100001025])]
    return (structure(runs,[r for r in log if r["record"]=="arm"])
             and header["schema"]==5 and header["statement_id"]=="03.1"
             and header["input_bytes"]==141316753 and header["input"]=="memory"
             and header["plan_source"]=="builder" and header["execution_mode"]=="serial"
             and header["node"]==0 and header["measured_cpu"]==2
             and header["plan_fingerprint"]=="b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d"
             and header["sql_statement_sha256"]=="92806b1d5edcf032f9f36b4a26c4df3a8754c146fef4cc021a355f1e53b894e8"
             and [(r["group"],r["config"]) for r in counter]==layout
             and all(r["read_format"]==15 and r["cpu"]==0 for r in counter)
             and [(r["arm_index"],r["when"]) for r in idle]==[(i,k) for i in range(20) for k in ("before","after")]
             and header["block_orders"]==ORDERS and
             log[-1].get("complete") and len(counter)==48 and
             (header["source"]=="fake" or (min(ids)>0 and len(set(ids))==48)) and
             len(idle)==40 and all(r["idle_ms"]==200 and r["imc"]["valid"]
                                  and r["b2cmi"]["valid"] for r in idle))


class ScreenResults:
    """Index rows in file order and check each execution against both digests."""

    def __init__(self, results):
        self.records = results
        self.rows = defaultdict(list)
        self.valid = True
        for record in results:
            if record["record"] == "row":
                values = self.rows[record["execution"]]
                self.valid &= record["row"] == len(values)
                values.append(record["values"])
        self.valid &= len(results) == 1 + 196 * 39 and len(self.rows) == 196
        self.hashes = {r["execution"]: r["typed_sha256"] for r in results
                       if r["record"] == "result"}

    def matches(self, run):
        execution = run["execution"]
        rows = self.rows[execution]
        encoded = "".join(json.dumps(x, sort_keys=True, separators=(",", ":")) + "\n"
                          for x in [self.records[0]["columns"], *rows])
        return (self.hashes.get(execution) == run["typed_sha256"] ==
                hashlib.sha256(encoded.encode()).hexdigest() and len(rows) == 38)


def screen(path):
    with open(path) as f:
        log = list(map(json.loads, f))
    header = log[0]
    runs = [r for r in log if r["record"]=="run"]
    valid = valid_screen_layout(log, runs)
    with open(path+".results.jsonl") as f:
        results = ScreenResults(list(map(json.loads, f)))
    valid &= results.valid
    streams = [groupby(generator(path),key=lambda x:x[0]) for generator in (sweeps,markers)]
    arms = defaultdict(dict)
    pending = {}
    pairs = 0
    for r in log:
        if r["record"]=="sample_cost":
            emit(r)
    with open(path+".calls","w") as detail:
        for arm, (_, records) in enumerate(groupby(runs,key=lambda x:(x["block"],x["mode"]))):
            sums, times = {}, defaultdict(list)
            good = True
            for run in records:
                e, m, b = run["execution"], run["mode"], run["block"]
                h,c = [batch(it,e) if run.get(k) else []
                       for it,k in zip(streams,("sweeps","markers"))]
                ok, d, ns = execute(run,h,c,header["reader_cpu"],detail)
                pair = match_markers(pending, run, c)
                if pair is not None:
                    ok &= pair["matched"]
                    pairs += 1
                    emit(pair)
                ok &= results.matches(run)
                good &= ok
                emit(dict(record="execution",execution=e,mode=m,block=b,
                          valid=ok,**report(d,ns)))
                for k,v in d.items():
                    if k in ("bad_sequences","lost_sequences","error"):
                        continue
                    if isinstance(v,list):
                        sums[k] = [x+y for x,y in zip(sums.get(k,[0]*len(v)),v)]
                    else:
                        sums[k] = sums.get(k,0)+v
                for k,v in ns.items():
                    times[k].extend(v)
            valid &= good
            summary = report(sums,times)
            arms[b][m] = summary
            emit(dict(record="arm",arm=arm,mode=m,block=b,valid=good,**summary))
    if pending or pairs!=49 or any(next(it,None) for it in streams):
        valid = False
    for b in range(4):
        if set(arms[b]) == set("BMPF"):
            emit(dict(record="block",block=b,series_valid=valid,**comparisons(arms[b],valid)))
    emit(dict(record="screen",source=header["source"],valid=valid,
              status="diagnostic" if valid else "inconclusive",
              assumption="Uniform traffic within each box bin. Periodic polling cannot prove request freshness."))
    if not valid:
        raise ValueError("inconclusive screen")


if __name__=="__main__":
    mode, path = sys.argv[1:]
    for suffix in (["",".sweeps"] if mode=="fresh" else ["",".sweeps",".markers",".results.jsonl"]):
        with open(path+suffix,"rb") as f:
            h = hashlib.sha256()
            for chunk in iter(lambda:f.read(1<<20),b""):
                h.update(chunk)
            emit(dict(raw=suffix,sha256=h.hexdigest()))
    try:
        {"fresh":fresh,"screen":screen}[mode](path)
    except Exception as exc:
        emit(dict(record=mode, status="inconclusive", error=repr(exc)))
        raise
