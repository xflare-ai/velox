#!/usr/bin/env python3
"""Replay schema 6. Reject invalid evidence even when a partial summary is available."""
import hashlib
import itertools
import json
import math
from pathlib import Path
import statistics
import sys
from collections import Counter, defaultdict


MASK = (1 << 64) - 1
GOLD = 0x9e3779b97f4a7c15
ORDERS = ("RMG GMR MRG RGM GRM MGR", "SMG GMS MSG SGM GSM MGS")
PATTERNS = "dense line permute nt64 cached nt8 warm register zero".split()
FAMILIES = ("imc", "b2cmi")
DIRECTIONS = ("read", "write", "total")
EVENTS = [
    ("L2_LINES_IN.ALL", 0x1f25, 0),
    ("OCR.READS_TO_CORE.LOCAL_SOCKET_DRAM", 0x12a, 0x70C004477),
    ("OCR.STREAMING_WR.ANY_RESPONSE", 0x12b, 0x10800),
    ("MEM_INST_RETIRED.ALL_STORES", 0x82d0, 0),
]
R2_EVENTS = [
    ("OFFCORE_REQUESTS.ALL_REQUESTS", 0x8021, 0),
    EVENTS[0],
    EVENTS[1],
    ("OCR.WRITE_ESTIMATE.MEMORY", 0x12b, 0xFBFF80822),
]
ORDERED = "87070d6c20497ea5578c0156822f73d4f1c3b669184d79e638eda1280709f6f8"
MULTI = "69d56e039ab81f3f6e695e66ddc3fe29a130542543f62799b4a8ac54e65bea02"


def emit(record, **kw):
    print(json.dumps(dict(record=record, **kw), separators=(",", ":"), allow_nan=False))


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def mix(x):
    x &= MASK
    x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9) & MASK
    x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & MASK
    return x ^ (x >> 31)


def seeds(i):
    arm = mix(7 + GOLD * (i + 1000))
    return arm, mix(arm + GOLD)


def draw(seed, key, ordinal):
    h = mix(seed)
    for field in (*key, ordinal):
        h = mix(h ^ field)
    return h


def latency_miss(ns):
    return ns>1000


def ratio(a, b):
    return a / b if b else None


def gate(a, b, k=1):
    q = ratio(a, b)
    low = 0 < b < 1024 * k
    status = ("UNDEFINED" if not b else "UNRESOLVED" if b < 0 or low else
              "PASS" if .95 <= q <= 1.05 else "REJECT")
    return dict(numerator=a, reference=b, ratio=q, low_resolution=low,
                negative_reference=b < 0, verdict=status,
                signed=(a-b)/k, absolute=abs(a-b)/k, signed_bytes=64*(a-b)/k,
                absolute_bytes=64*abs(a-b)/k)


def combine(statuses):
    s = set(statuses)
    if "INVALID" in s:
        return "INVALID"
    if "REJECT" in s:
        return "REJECT"
    return "PASS" if s == {"PASS"} else "UNRESOLVED"


def interval(values):
    if None in values:
        return None
    ordered = sorted(statistics.median(sample) for sample in itertools.product(values, repeat=6))
    def linear(p):
        x = p * (len(ordered)-1)
        j = int(x)
        return ordered[j]+(x-j)*(ordered[j+1]-ordered[j])
    return [linear(.025), linear(.975)]


def stats(xs):
    a = sorted(xs)
    return dict(n=len(a), p50=statistics.median(a), p95=a[math.ceil(.95*len(a))-1],
                p99=a[math.ceil(.99*len(a))-1], maximum=a[-1])


def sub(b, a):
    out = [y-x for x,y in zip(a,b)]
    require(len(out)==4 and min(out)>=0, "backward counts or child underflow")
    return out


def add(a, b):
    for i, x in enumerate(b):
        a[i] += x


def directions(v, event_set="88"):
    if event_set == "R2":
        read = v[0] - 2*v[1] + v[2]
        return [read, v[3], read+v[3]]
    return [v[1],v[2],v[1]+v[2]]


def rows(path):
    with open(path) as f:
        for line in f:
            require(line.endswith("\n"), "truncated JSONL record")
            yield json.loads(line)


def check_events(records, header):
    event_set = header.get("event_set", "88")
    require(event_set in ("88", "R2"), "unknown event set")
    expected = R2_EVENTS if event_set == "R2" else EVENTS
    counters = [c for c in records if c["record"] == "counter" and c["family"] == "thread"]
    require(len(counters) == 4, "missing thread events")
    for i, (c, event) in enumerate(zip(counters, expected)):
        # Legacy schema 6 omitted PERF_TYPE_RAW (4).
        pmu_type = c.get("type", 4 if event_set == "88" else None)
        require(all(type(x) is int for x in (c["index"], c["config"], c["config1"], pmu_type))
                and c["index"] == i and (c["event"], c["config"], c["config1"]) == event
                and pmu_type == 4, "core event mapping")
    return event_set


class Audit:
    def __init__(self, records):
        self.times = defaultdict(list)
        self.misses = Counter()
        self.last = [0]*4
        self.enabled = [0]*4
        self.index = {}
        self.previous = 0
        self.end = 0
        self.series = "controls"
        self.owner = -1
        self.boxes = {}
        self.ids = []
        self.last_packet = {}
        header, = [r for r in records if r["record"] == "header"]
        self.event_set = check_events(records, header)
        live = header["source"] == "imc"
        require(live or header["source"] == "fake", "source")
        if header["design"] == "controls":
            require(header["store_bits"] == (512 if live else 256), "store width")
        types = {}
        ids = set()
        for c in records:
            if c["record"] != "counter":
                continue
            i, f = c["index"], c["family"]
            require(c["id"]>0 and c["id"] not in ids and c["read_format"]==15,"ID or format")
            ids.add(c["id"])
            if f=="thread":
                require(i==len(self.ids)
                        and c["supported"] and c["pinned"]==(i==0) and c["exclude_hv"]
                        and c["exclude_kernel"] and c["pid"]==0 and c["cpu"]==-1,"core event")
                self.ids.append(c["id"])
            else:
                configs = {"imc":[0xcf05,0xcf06,0xf005,0xf006],"b2cmi":[0x100000424,0x100001025]}
                require(0<=i<32 and c["config"]==configs[f][i%4] and c["cpu"]==0 and
                        c["group"]==8*FAMILIES.index(f)+i//4,"uncore event")
                # PMU type numbers come from sysfs at open, and vary by boot.
                # Every member of a box shares its type. Boxes are distinct.
                pmu = f"uncore_{f}_{i//4}"
                typ = c["type"]
                require(c["pmu"] == pmu and (f,i) not in self.boxes and
                        type(typ) is int and (0 < typ < 2**32 if live else typ == 0)
                        and types.setdefault(pmu, typ) == typ, "PMU identity")
                self.boxes[f,i]=c["id"]
        require(len(types) == 16 and (not live or len(set(types.values())) == 16),
                "missing or duplicate PMU type")
        require(len(self.ids)==4 and len(self.boxes)==48,"incomplete groups")

    def core(self, s, kind, call=None):
        begin,end,ns,*slots=s
        require(0<begin<end and begin>=self.end and ns==end-begin and len(slots)==4,"snapshot order")
        self.end=end
        v=[]
        for i,(ident,seq,index,cap,width,offset,en,run,raw,value,retry,error) in enumerate(slots):
            require(ident==self.ids[i] and not seq%2 and index>0 and cap and 1<=width<=64
                    and self.index.setdefault(i,(index,width))==(index,width)
                    and en==run>=self.enabled[i] and 0<=retry<8 and not error,"metadata")
            sign=1<<(width-1)
            count=(((raw & (2*sign-1))^sign)-sign+offset)&MASK
            require(count==value and value>=self.last[i],"raw value")
            self.enabled[i]=en
            v.append(value)
        self.last=v
        key=self.series,kind
        self.times[key].append(ns)
        if latency_miss(ns):
            self.misses[key]+=1
            emit("miss",series=self.series,kind=kind,owner=self.owner,call=call,begin=begin,
                 ns=ns,retries=[x[-2] for x in slots])
        return v

    def check(self, r, scope, owner):
        self.owner=owner
        require(r["record"]=="check" and r["scope"]==scope and r["owner"]==owner
                and r["cpu"]==2 and r["valid"],"check scope")
        a=self.core(r["a"],scope+"_a")
        begin,end,n,err,nr,en,run,*data=r["packet"]
        b=self.core(r["b"],scope+"_b")
        require(r["a"][1]<=begin<end<=r["b"][0] and n==88 and not err and nr==4
                and en==run>self.previous and data[1::2]==self.ids
                and all(x<=z<=y for x,y,z in zip(a,b,data[::2])),"bracket")
        self.previous=en

    def family(self,r,f):
        w=r[f]
        width=4 if f=="imc" else 2
        require(w["valid"] and len(w["boxes"])==8,"family status")
        for side,stamp in (("a","start"),("b","finish")):
            t=w[stamp];last=t["begin_ns"]
            for i,box in enumerate(w["boxes"]):
                require(box["group"] == 8*FAMILIES.index(f)+i, "box identity")
                begin,end,n,err,nr,en,run,*data=box[side]
                require(last<=begin<end<=t["end_ns"] and n==8*(3+2*width)
                        and nr==width and not err and en==run>0 and
                        data[1:width*2:2]==[self.boxes[f,i*4+j] for j in range(width)],"uncore packet")
                prev=self.last_packet.get((f,i))
                if prev:
                    require(prev[0]<en and all(x<=y for x,y in zip(prev[1],data[:2*width:2])),"uncore reversal")
                self.last_packet[f,i]=(en,data[:2*width:2])
                last=end
            require(t["mid_ns"]==(t["begin_ns"]+t["end_ns"])//2,"midpoint")
        for box in w["boxes"]:
            require(box["counts"]==[box["b"][7+i*2]-box["a"][7+i*2] for i in range(width)]
                    and box["enabled_ns"]==box["running_ns"]==box["b"][5]-box["a"][5],"box delta")
        counts=list(map(sum,zip(*(b["counts"] for b in w["boxes"]))))
        a,b=sum(counts[:width//2]),sum(counts[width//2:])
        require(counts==w["counts"] and a==w["read_count"] and b==w["write_count"],"family sum")
        return [a,b,a+b]

    def window(self,r):
        for side in ("before","after"):
            p=r["placement_"+side]
            if r["record"]=="run":
                require(p["pages_checked"]>0,"no placement evidence")
            require(p["affinity"]==[2] and p["cpu"]==2 and p.get("pages_checked")==p.get("pages_on_node"),"placement")
        require(r["valid"] and "measured_cpu_sibling" in r["cpu_activity"],"execution")
        if r["record"] == "run":
            for name, bounds in (("inner", "drain"), ("primary", "wall")):
                begin, end = r[bounds]
                require(begin == r[name+"_start_ns"] and end == r[name+"_end_ns"]
                        and end-begin == r[name+"_wall_ns"] > 0, name+" duration")
        a,b=r["core"]
        im,bc=r["imc"],r["b2cmi"]
        require(r["wall"][0]<=im["start"]["begin_ns"]<=im["start"]["end_ns"]<=bc["start"]["begin_ns"]
                <=bc["start"]["end_ns"]<=a[0]<a[1]<=r["drain"][0]<=r["drain"][1]<=b[0]<b[1]
                <=bc["finish"]["begin_ns"]<=bc["finish"]["end_ns"]<=im["finish"]["begin_ns"]
                <=im["finish"]["end_ns"]<=r["wall"][1],"boundary order")
        for side in ("start","finish"):
            require(r[side+"_skew_ns"]==abs(im[side]["mid_ns"]-bc[side]["mid_ns"]),"skew")
        return {f:self.family(r,f) for f in FAMILIES}

    def report(self):
        for key,xs in self.times.items():
            emit("cost",series=key[0],kind=key[1],**stats(xs),misses=self.misses[key])


def idle(audit, it, when, **labels):
    r=next(it)
    require(r["record"]=="idle" and r["when"]==when and r["idle_ms"]==200
            and all(r[k]==v for k,v in labels.items()),"idle identity")
    for f in FAMILIES:
        audit.family(r,f)
        require(r[f]["finish"]["begin_ns"]-r[f]["start"]["end_ns"]>=200000000,"idle duration")


def controls(audit,it):
    for j in range(6):
        audit.check(next(it),"calibration_before",j)
        for k in range(2500):
            r=next(it)
            require((r["record"],r["round"],r["index"])==("calibration",j,k),"calibration")
            audit.core(r["core"],"calibration",k)
        audit.check(next(it),"calibration_after",j)
    require(next(it)["record"]=="allocation","allocation")
    n=1<<24
    targets=defaultdict(list)
    checks=[]
    for i in range(108):
        pat=PATTERNS[i//12]
        block=i//2%6
        order="RG" if block%2 else "GR"
        mode=order[i%2]
        labels=dict(execution=i,pattern=pat,block=block,mode=mode,order=order)
        audit.check(next(it),"arm_before",i)
        idle(audit,it,"before",**labels)
        audit.check(next(it),"run_before",i)
        r=next(it)
        require(r["record"]=="control" and all(r[k]==v for k,v in labels.items()),"control order")
        init=11+2*i
        words=8*n if pat in ("nt64","cached","nt8") else 0
        expected=dict(dense=init*n*8,line=init*n,permute=init*n,warm=init*n,register=n*(n-1)//2).get(pat,0)
        payload=0 if pat in ("register","zero") else n*(64 if pat in ("dense","nt64","cached") else 8)
        require(r["payload"]==payload and r["lines"]==n and r["initial"]==init and r["written"]==init+1
                and r["words"]==r["matched"]==words and r["sum"]==r["expected"]==expected
                and r["setup"][2]<=r["wall"][0]<=r["wall"][1]<=r["verify"][0],"sentinels")
        direct=audit.window(r)
        a=audit.core(r["core"][0],"boundary_start")
        vectors={}
        require(("call" in r)==(mode=="R"),"synthetic endpoint")
        if mode=="R":
            require(r["drain"][0]<=r["call"][0][0] and r["call"][1][1]<=r["drain"][1],"control bounds")
            x=audit.core(r["call"][0],"enter")
            vectors["call"]=sub(audit.core(r["call"][1],"exit"),x)
        vectors["thread"]=sub(audit.core(r["core"][1],"boundary_end"),a)
        counts={**direct,**{k:directions(v,audit.event_set) for k,v in vectors.items()}}
        blank=pat in ("register","zero")
        targets_here={}
        if pat in ("dense","line","permute","nt64","cached"):
            d=int(pat in ("nt64","cached"))
            for key,v in counts.items():
                targets_here[key]=gate(v[d],n)
                targets[pat,mode,key].append((v[d],n))
            for key in vectors:
                for f in FAMILIES:
                    k=key+"/"+f
                    targets_here[k]=gate(counts[key][d],counts[f][d])
                    targets[pat,mode,k].append((counts[key][d],counts[f][d]))
            checks.extend(g["verdict"] for g in targets_here.values())
        emit("control",**labels,counts=counts,events=vectors,payload=r["payload"],
             core_direct=None if blank else {k+"/"+f:[gate(a,b) for a,b in zip(counts[k],counts[f])]
                                             for k in vectors for f in FAMILIES},
             per_line=None if blank else {k:[x/n for x in v] for k,v in {**direct,**vectors}.items()},
             targets=targets_here)
        audit.check(next(it),"run_after",i)
        idle(audit,it,"after",**labels)
        audit.check(next(it),"arm_after",i)
    for key,pairs in targets.items():
        a,b=zip(*pairs)
        g=gate(statistics.median(a),statistics.median(b))
        if all(b):
            q=statistics.median(x/y for x,y in pairs)
            g["median_ratio"]=q
            if g["verdict"] in ("PASS", "REJECT"):
                g["verdict"]="PASS" if .95<=q<=1.05 else "REJECT"
        else:
            g["verdict"]="UNDEFINED"
        checks.append(g["verdict"])
        emit("control_median",key=key,**g)
    return dict(targets=combine(checks),rejected=checks.count("REJECT"),comparisons=len(checks))


def validate_results(path, runs):
    it=rows(path+".results.jsonl")
    schema=next(it)
    require(schema["record"]=="result_schema" and
            [c["type"].replace(" ","") for c in schema["columns"]]==
            ["BIGINT","BIGINT","VARCHAR","DECIMAL(38,2)"],"columns")
    for i,r in enumerate(runs):
        result=next(it)
        require(result["record"]=="result" and result["execution"]==i and result["rows"]==38
                and result["mode"]==r["mode"] and result["typed_sha256"]==r["typed_sha256"]==runs[0]["typed_sha256"]
                and result["canonical_ordered_sha256"]==r["canonical_ordered_sha256"]==ORDERED
                and result["canonical_multiset_sha256"]==r["canonical_multiset_sha256"]==MULTI,"digest")
        lines=[]
        for j in range(38):
            row=next(it)
            require((row["record"],row["execution"],row["row"])==("row",i,j),"typed row")
            values=row["values"]
            cents=int(values[-1])
            values[-1]=("-" if cents<0 else "")+f"{abs(cents)//100}.{abs(cents)%100:02d}"
            lines.append((json.dumps(values,separators=(",",":"),ensure_ascii=False)+"\n").encode())
        require(hashlib.sha256(b"".join(lines)).hexdigest()==ORDERED and
                hashlib.sha256(b"".join(sorted(lines))).hexdigest()==MULTI,"row contents")
    require(next(it,None) is None,"extra result")


def zero():
    return [0]*4


def compact_schedule():
    with open(Path(__file__).with_name("compact_schedule.inc")) as f:
        return json.loads("[" + f.read() + "]")


def compact_identity(r, matched, events=None, ordinal=None):
    identity = r["identity"]
    counts = identity["counts"]
    require(r["eligible"] == r["exits"] == 7536 and identity["max_depth"] == 1
            and r["selected"] == 0 and r["snapshots"] == 2, "compact coverage")
    require(all(type(x) is int for row in counts for x in row)
            and sum(row[3] for row in counts) == 7536, "compact counts")
    if events is not None:
        digest = 14695981039346656037
        for row, side in events:
            _, _, _, _, depth, _, _, split, driver, p, _, _, op, m, n = row[:15]
            require(depth == 0 and split == 4294967295 and driver == 0
                    and 0 <= p < 32 and 0 <= op < 64, "compact identity")
            for word in (1 + side, split, driver, p, op, m, n, depth):
                digest = ((digest ^ word) * 1099511628211) & MASK
        require(str(digest) == identity["digest"], "marker digest mismatch")
        require(counts == [[*key, n] for key, n in sorted(ordinal.items()) if n],
                "marker count mismatch")
    else:
        require(r["counts_zeroed_before_timing"] is True, "missing reset")
    key = r["block"], r["repeat"]
    if key in matched:
        previous = matched.pop(key)
        require(previous["counts"] == counts, "C/M count mismatch")
        require(previous["digest"] == identity["digest"], "C/M digest mismatch")
    else:
        matched[key] = identity


def perturbation(a, b, low_a=False, low_b=False, k=12):
    limit = k * 1024
    low = a < limit or b < limit or low_a or low_b
    q = a / b if a and b else None
    hit = 95*b <= 100*a <= 105*b
    status = ("UNDEFINED" if q is None else "UNRESOLVED" if low else
              "PASS" if hit else "REJECT")
    return dict(numerator=a, reference=b, signed=a-b, absolute=abs(a-b),
                ratio=q, within_5pct=hit if q is not None else None,
                disjoint=95*max(a,b) > 105*min(a,b), low_resolution=low,
                low_arm=[a < limit, b < limit], low_execution=[low_a, low_b],
                verdict=status)


def compact_score(blocks):
    primary = []
    for comparison in ("C/G", "M/G", "C/M"):
        a, b = comparison.split("/")
        for metric in ("primary_wall_ns", "inner_wall_ns", "thread_cpu_ns", "process_cpu_ns"):
            pairs = [[block[a][1][metric], block[b][1][metric]] for block in blocks]
            ratios = [x/y for x, y in pairs]
            emit("timing", comparison=comparison, metric=metric, sums=pairs,
                 ratios=ratios, median=statistics.median(ratios), interval=interval(ratios))
        for family in FAMILIES:
            for j, direction in enumerate(DIRECTIONS):
                checks = []
                for block in blocks:
                    x, y = block[a], block[b]
                    check = perturbation(x[0][family][j], y[0][family][j],
                                         x[2][family][j], y[2][family][j])
                    pairs = [perturbation(u[family][j], v[family][j], k=1)
                             for u, v in zip(x[3], y[3])]
                    check["paired_hits"] = sum(p["verdict"] == "PASS" for p in pairs)
                    check["paired_verdicts"] = [p["verdict"] for p in pairs]
                    checks.append(check)
                ratios = [c["ratio"] for c in checks]
                statuses = [c["verdict"] for c in checks]
                if comparison == "C/G":
                    primary.extend(statuses)
                emit("traffic", descriptive=True, comparison=comparison, family=family,
                     direction=direction, blocks=checks, paired_hits=statuses.count("PASS"),
                     median=None if None in ratios else statistics.median(ratios),
                     interval=interval(ratios), verdict=combine(statuses))
    return combine(primary)


def calls(audit, it, r, matched, coverage):
    i=r["execution"]
    mode=r["mode"]
    n=r["eligible"]
    require((mode=="G")== (n==0) and r["exits"]==n and all(r[k]==0 for k in
            ("dropped","throws","foreign","outstanding","errors")),"listener loss")
    compact = getattr(audit, "compact", False)
    if compact:
        require(n == (0 if mode == "G" else 7536), "unexpected paired calls")
    if compact and mode == "C":
        compact_identity(r, matched)
        ordinal = Counter({(p, o, m): n for p, o, m, n in r["identity"]["counts"]})
        n = 0
    else:
        ordinal = Counter()
    operators={(x["pipeline"],x["operator"]):(x["plan_node"],x["operator_type"]) for x in r["operators"]}
    trace=[]
    selected=0
    events=[None]*(2*n)
    seed=int(r["d_seed"])
    for j in range(n):
        row=next(it)
        owner,task,k,parent,depth,entry,exit_,split,driver,p,plan,typ,op,m,num,take,threw,h,a,b=row
        key=p,op,m
        require(owner==i and task==r["task"] and k==j and num==ordinal[key] and not threw
                and 0<entry<exit_<=2*n and not events[entry-1] and not events[exit_-1],"call identity")
        require(operators[p,op]==(plan,typ) and driver==0 and 0<=m<8,"operator identity")
        trace.append(row[2:15])
        ordinal[key]+=1
        expected=draw(seed,key,num) if mode=="S" else None
        require(h==expected and take==(mode=="R" or (mode=="S" and h<1<<58)),"draw")
        selected+=take
        events[entry-1]=(row,0)
        events[exit_-1]=(row,1)
    require(selected==r["selected"],"selected count")
    if compact and mode == "M":
        require(all(event[0][2] == j // 2 and event[1] == j % 2
                    for j, event in enumerate(events)), "unexpected compact entry order")
        compact_identity(r, matched, events, ordinal)
    if mode!="G" and not compact:
        key=r["block"],r["repeat"]
        if key in matched:
            require(matched.pop(key)==trace,"M trace mismatch")
        else:
            matched[key]=trace
    if mode != "G":
        for op in r["operators"]:
            p,o=op["pipeline"],op["operator"]
            b,g,a,f=op["timing_counts"]
            require(ordinal[p,o,1]==b and ordinal[p,o,4]==a and ordinal[p,o,5]+ordinal[p,o,6]==f
                    and (ordinal[p,o,3]==g or (o==0 and ordinal[p,o,3]<g)),"driver counts")
    stack=[]
    total,weighted=zero(),zero()
    last=r["drain"][0]
    unknown=0
    for row,side in events:
        j,parent,depth=row[2:5]
        key=(row[9],row[12],row[13])
        take=row[15]
        begin,c,d,end,x,y,s=row[18+side]
        require(last<=begin<=x<=y<=c<=d<=end<=r["drain"][1] and (s is not None)==take,"callback bounds")
        last=end
        label="exit" if side else "enter"
        for name,cost in (("callback",end-begin),("copy",d-c)):
            audit.times[audit.series,mode+"_"+label+"_"+name].append(cost)
        if take:
            require(s[:2]==[x,y],"endpoint bounds")
            v=audit.core(s,mode+"_"+label,j)
        else:
            v=None
        if not side:
            require(len(stack)==depth and parent==(stack[-1][0] if stack else -1),"ancestry")
            stack.append([j,v,zero(),0,False,False])
            continue
        slot,first,child,child_ns,nested,missing=stack.pop()
        require(slot==j,"non-LIFO exit")
        body=begin-row[18][3]-child_ns
        require(body>=0,"negative body")
        inc=sub(v,first) if take else None
        if stack:
            stack[-1][3]+=end-row[18][0]
            stack[-1][4]=True
            if take:
                add(stack[-1][2],inc)
            else:
                stack[-1][5]=True
        cov=coverage[key]
        cov[0]+=1
        cov[1]+=take
        cov[2]+=body
        cov[3]+=body*take
        cov[4]+=bool(stack or nested)
        if audit.event_set == "R2" and mode == "S" and not take and (stack or nested):
            emit("unselected_nested", series=audit.series, execution=i, index=j, parent=parent)
        if take:
            unknown+=missing
            raw=inc if mode=="S" else sub(inc,child)
            if audit.event_set == "R2":
                emit("call", series=audit.series, execution=i, mode=mode, index=j,
                     inclusive=directions(inc,"R2"),
                     exclusive=directions(raw,"R2") if mode=="R" else None,
                     missing_child=missing, disjoint=not stack and not nested)
            add(total,raw)
            add(cov[5],raw)
            if mode=="S" and not stack and not nested:
                add(weighted,[64*x for x in raw])
                add(cov[6],[64*x for x in raw])
    require(not stack,"open frames")
    return total,weighted,unknown


def sample_stats(c):
    n,s,t,u,nested,raw,weighted=c
    return dict(eligible=n,selected=s,coverage=ratio(s,n),body_ns=t,selected_ns=u,
                body_coverage=ratio(u,t),nested=nested,raw=raw,disjoint_64x=weighted)


def summarize_arm(audit,it,call_rows,matched,arm_idx,i,block,order,pos):
    mode=order[pos]
    labels=dict(series=audit.series,arm_index=arm_idx,block=block,position=pos,mode=mode,
                phase="warmup" if block<0 else "primary")
    audit.check(next(it),"arm_before",arm_idx)
    idle(audit,it,"before",**labels)
    k=1 if block<0 else 12
    sums=defaultdict(zero)
    times=Counter()
    low = {f: [False]*3 for f in FAMILIES}
    callbacks = 0
    executions = []
    coverage=defaultdict(lambda:[0,0,0,0,0,zero(),zero()])
    for rep in range(k):
        idx=i+rep
        audit.check(next(it),"run_before",idx)
        r=next(it)
        require(r["record"]=="run" and all(r[z]==v for z,v in labels.items()) and
                (r["order"],r["repeat"],r["execution"],r["repeats"])==(order,rep,idx,k),"run order")
        require((int(r["arm_seed"]),int(r["d_seed"]))==seeds(idx) and int(r["root_seed"])==7,"seed")
        require(r["reference_check"]=="match" and r["result_rows"]==38 and not r["spilled_bytes"]
                and r["execution_mode"]=="Serial" and r["task_state"]=="Finished"
                and r["splits_total"]==r["splits_finished"] and all(o["drivers"]==1 for o in r["operators"]),"query")
        vectors=audit.window(r)
        start=audit.core(r["core"][0],mode+"_boundary_start")
        raw,weighted,unknown=calls(audit,call_rows,r,matched,coverage)
        thread=sub(audit.core(r["core"][1],mode+"_boundary_end"),start)
        if audit.compact:
            require(r["design"] == "compact" and r["policy"]["listener"] == mode
                    and r["snapshots"] == 2 and (mode != "G" or "identity" not in r)
                    and all(len(r[f]) == 2 and min(r[f]) >= 0
                            for f in ("thread_faults", "process_faults")), "run metadata")
            executions.append(vectors)
            for family, values in vectors.items():
                add(sums[family], values)
                for j, value in enumerate(values):
                    low[family][j] |= value < 1024
            for metric in ("primary_wall_ns","thread_cpu_ns","process_cpu_ns","inner_wall_ns"):
                require(r[metric] > 0, "invalid duration")
                times[metric] += r[metric]
            callbacks += r["eligible"] + r["exits"]
            emit("execution", **labels, execution=idx, repeat=rep, thread=thread,
                 descriptive=True, counts=vectors, paired_calls=r["eligible"],
                 callbacks=r["eligible"] + r["exits"], identity=r.get("identity"))
            audit.check(next(it), "run_after", idx)
            continue
        vectors["thread"]=directions(thread,audit.event_set)
        source = "selected_raw" if audit.event_set == "R2" and mode == "S" else "E"
        vectors[source]=directions(raw,audit.event_set)
        vectors["weighted"]=directions(weighted,audit.event_set)
        residual = sub(thread,raw) if mode == "R" else None
        if audit.event_set == "R2" and residual is not None:
            vectors["outside"]=directions(residual,"R2")
        for name,v in vectors.items():
            add(sums[name],v)
        for name in ("primary_wall_ns","thread_cpu_ns","process_cpu_ns","inner_wall_ns"):
            times[name]+=r[name]
        for f in FAMILIES:
            times[f]+=r[f]["finish"]["mid_ns"]-r[f]["start"]["mid_ns"]
        emit("execution",**labels,execution=idx,thread=thread,raw=raw,disjoint_64x=weighted,
             unknown_exclusive=unknown,residual=residual,
             counts=vectors,eligible=r["eligible"],selected=r["selected"])
        audit.check(next(it),"run_after",idx)
    idle(audit,it,"after",**labels)
    audit.check(next(it),"arm_after",arm_idx)
    arm=next(it)
    require(arm["record"]=="arm" and all(arm[z]==v for z,v in labels.items()) and arm["order"]==order
            and arm["first_execution"]==i and arm["repeats"]==k and
            times["primary_wall_ns"]==arm["primary_wall_ns"] and
            times["inner_wall_ns"]==arm["inner_wall_ns"],"arm identity")
    if audit.compact:
        for name in ("interrupts", "softirqs"):
            irq = arm["cpu2"][name]
            require(irq and all(0 <= a <= b and b-a == delta for a,b,delta in irq.values()),
                    "interrupt evidence")
        counts = {name: v[:3] for name,v in sums.items()}
        emit("arm", **labels, k=k, counts=counts, descriptive=True, times=times,
             callbacks=callbacks, cpu2=arm["cpu2"], low_execution=low)
        return counts, times, low, executions
    missed=[]
    pooled=[0,0,0,0,0,zero(),zero()]
    for key,c in sorted(coverage.items()):
        for j in range(5):
            pooled[j]+=c[j]
        for j in (5,6):
            add(pooled[j],c[j])
        if mode=="S" and not c[1]:
            missed.append(key)
        emit("stratum",**labels,key=key,**sample_stats(c))
    counts={name:v[:3] for name,v in sums.items()}
    emit("arm",**labels,k=k,counts=counts,times=times,missed_strata=missed,
         strata=len(coverage),incomplete=bool(missed or pooled[4]),**sample_stats(pooled))
    return counts,times


def contrast(series,block,arms,mode,history,r2=False):
    comparisons={}
    overhead={}
    for high,low in (("M","G"),(mode,"G"),(mode,"M")):
        x,tx=arms[high]
        y,ty=arms[low]
        metrics={key:ratio(tx[key],ty[key]) for key in tx if key not in FAMILIES}
        for f in FAMILIES:
            metrics[f+"_rates_per_s"]={high:[a*1e9/tx[f] for a in x[f]],low:[a*1e9/ty[f] for a in y[f]]}
            metrics[f+"_counts"]=[ratio(a,b) for a,b in zip(x[f],y[f])]
            metrics[f+"_rates"]=[ratio(a*ty[f],b*tx[f]) for a,b in zip(x[f],y[f])]
        overhead[high+"/"+low]=metrics
    x=arms[mode][0]
    for j,direction in enumerate(DIRECTIONS):
        pairs={}
        sources = ["E"] if mode=="R" else ["selected_raw" if r2 else "E", "weighted"]
        for src in sources:
            pairs[src+"/thread"]=x[src],x["thread"]
            for f in FAMILIES:
                for other in (mode,"G"):
                    pairs[src+"/"+other+"_"+f]=x[src],arms[other][0][f]
        for f in FAMILIES:
            pairs[mode+"/G_"+f]=x[f],arms["G"][0][f]
            for arm in ("G","M",mode):
                c=arms[arm][0]
                pairs[arm+"_thread/"+f]=c["thread"],c[f]
        comparisons[direction]={}
        for name,(a,b) in pairs.items():
            g=gate(a[j],b[j],12)
            comparisons[direction][name]=diagnostic(g) if r2 else g
            history[direction,name].append(g)
    emit("block",series=series,block=block,overhead=overhead,comparisons=comparisons)


def diagnostic(g):
    return dict(g, verdict="DIAGNOSTIC", would_be=g["verdict"])


def score(series,history,r2=False):
    statuses=defaultdict(list)
    for (direction,key),gates in history.items():
        require(len(gates)==6,"short series")
        qs=[g["ratio"] for g in gates]
        ci=interval(qs)
        verdict=combine(g["verdict"] for g in gates)
        if verdict=="PASS" and not (.95<=ci[0]<=ci[1]<=1.05):
            verdict="REJECT"
        emit("interval",series=series,direction=direction,key=key,blocks=qs,
             median=statistics.median(qs) if ci else None,interval=ci,
             **(dict(comparison="DIAGNOSTIC",would_be=verdict) if r2 else dict(comparison=verdict)),
             required=series=="primary" and not key.startswith("M_thread"))
        if not key.startswith("M_thread"):
            statuses[direction].append(verdict)
    return {d:combine(v) for d,v in statuses.items()}


def screen(path,audit,records,it):
    r2 = audit.event_set == "R2"
    runs=[r for r in records if r["record"]=="run"]
    plan,=[r for r in records if r["record"]=="plan"]
    expected = 219 if audit.compact else 438
    if audit.compact:
        mappings = set()
        for run in runs:
            operators = {(o["pipeline"], o["operator"]): (o["plan_node"], o["operator_type"])
                         for o in run["operators"]}
            require(operators and len(operators) == len(run["operators"]), "duplicate operator")
            mappings.add(tuple(sorted(operators.items())))
        require(len(mappings) == 1, "changed operator mapping")
        require(plan["plan_fingerprint"] == "b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d"
                and len({r["task"] for r in runs}) == expected, "compact plan or tasks")
    require(len(runs)==expected and len(set(r["d_seed"] for r in runs))==expected and
            all(r["plan_fingerprint"]==plan["plan_fingerprint"] for r in runs),"plan, execution count or seeds")
    validate_results(path,runs)
    call_rows=rows(path+".calls")
    arm_idx=i=0
    results={}
    if audit.compact:
        audit.series = "primary"
        blocks = []
        for block, order in enumerate(compact_schedule(), -1):
            matched, arms = {}, {}
            for pos, mode in enumerate(order):
                arms[mode] = summarize_arm(audit, it, call_rows, matched, arm_idx, i, block, order, pos)
                arm_idx += 1
                i += 1 if block < 0 else 12
            require(not matched, "missing compact pair")
            if block >= 0:
                blocks.append(arms)
        require(next(call_rows,None) is None, "extra marker rows")
        return dict(low_traffic_perturbation=compact_score(blocks), descriptive=True)
    for j,series in enumerate(("primary","secondary")):
        audit.series=series
        history=defaultdict(list)
        matched={}
        for block,order in enumerate((("GMS" if j else "GMR"),*ORDERS[j].split()),-1):
            arms={}
            for pos,mode in enumerate(order):
                arms[mode]=summarize_arm(audit,it,call_rows,matched,arm_idx,i,block,order,pos)
                arm_idx+=1
                i+=1 if block<0 else 12
            require(not matched,"unpaired trace")
            if block>=0:
                contrast(series,block,arms,"S" if j else "R",history,r2)
        directions_score=score(series,history,r2)
        results[series]=directions_score if not j else "DIAGNOSTIC"
        emit("series",series=series,agreement=directions_score if not (j or r2) else "DIAGNOSTIC",
             **(dict(would_be=directions_score) if r2 else {}),
             unavailable=["initialize","needsInput","close","source getOutput with lazy IO","individual finish methods"])
    require(next(call_rows,None) is None,"trailing calls")
    return results


def fingerprints(mode, path):
    require(mode in ("controls", "screen", "compact"), "mode")
    result = {}
    for suffix in ([""] if mode == "controls" else ["", ".calls", ".results.jsonl"]):
        h = hashlib.sha256()
        with open(path+suffix, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        result[suffix] = h.hexdigest()
    return result


def verify(mode, path, summary, reviewed=None, reviewed_summary=None, *, event_set="88"):
    """Require one terminal live verdict and rehash all retained raw inputs."""
    if reviewed_summary is not None or (event_set == "R2" and reviewed is not None):
        require(reviewed and reviewed_summary == fingerprints("controls", summary)[""],
                "reviewed summary hash mismatch")
    hashes = {}
    verdict = None
    for row in rows(summary):
        require(verdict is None, "record after verdict")
        if row["record"] == "input":
            require(row["suffix"] not in hashes, "duplicate input")
            hashes[row["suffix"]] = row["sha256"]
        if row["record"] == "verdict":
            verdict = row
    require(verdict and verdict["mode"] == mode and verdict["source"] == "imc"
            and verdict["evidence"] == "VALID"
            and verdict.get("event_set", "88") == event_set
            and (verdict["verdict"] == "DIAGNOSTIC" if event_set == "R2" and mode in ("screen", "compact")
                 else verdict["verdict"] in ("PASS", "REJECT", "UNRESOLVED")),
            "missing or invalid live verdict")
    require(hashes == fingerprints(mode, path) and verdict["input_sha256"] == hashes[""],
            "retained input hash mismatch")
    metadata = [r for r in rows(path) if r["record"] in ("header", "counter")]
    header, = [r for r in metadata if r["record"] == "header"]
    require(check_events(metadata, header) == event_set, "wrong retained event set")
    require(header["source"] == "imc" and
            header["design"] == ("rdpmc" if mode == "screen" else mode),
            "wrong retained source or mode")
    if reviewed is not None:
        require(mode == "controls" and reviewed == hashes[""], "reviewed hash mismatch")
    print(json.dumps(verdict, separators=(",", ":")))


def summarize(mode,path):
    hashes = fingerprints(mode, path)
    for suffix, digest in hashes.items():
        emit("input", suffix=suffix, sha256=digest)
    records=list(rows(path))
    for r in records:
        if r["record"]=="failure":
            emit("stopped",reason=r["reason"])
    header,=[r for r in records if r["record"]=="header"]
    require(header["schema"]==6 and header["source"] in ("fake","imc") and
            header["measured_cpu"]==2 and header["node"]==header["package"]==0,"header")
    compact = mode == "compact"
    if mode in ("screen", "compact"):
        ref=header["reference"]
        require(ref["ordered_sha256"]==ORDERED and ref["multiset_sha256"]==MULTI
                and header["sql_file_sha256"]==ref["sql_sha256"] and not header["reader"]["spill_enabled"]
                and len(header["input_files"])==3 and all(x["manifest_match"] for x in header["input_files"]),"input evidence")
        if compact:
            require(header["event_set"] == "R2" and header["arms"] == "GMC"
                    and header["box_cpu"] == 0 and header["idle_scope"] == "arm"
                    and header["idle_ms"] == 200 and header["warmup_runs"] == 1
                    and header["warmup_order"] == compact_schedule()[0]
                    and {x["table"]: x["sha256"] for x in header["input_files"]} == {
                        "date_dim": "c4979cea2bb0da8fcdb80cfc1dc767a6053dabe1b5a86f8495875e965009351c",
                        "item": "d85d22763ee74f5477fc3d36561a96749d61f714fb1562653ec061c56ecc349b",
                        "store_sales": "b287e4ff83589075fcedbfa93ca9b6a1338b660691e02cad112656cb15d9f6f7"},
                    "compact input or schedule")
        require(header["design"] == ("compact" if compact else "rdpmc")
                and header["block_orders"] == (compact_schedule()[1:] if compact else " ".join(ORDERS).split())
                and header["input"]=="memory" and not header["data_cache"]
                and header["input_pages_check"]["at_start"]["all_on_node"],"screen design")
    else:
        require(header["design"]=="controls","controls design")
    audit=Audit(records)
    audit.compact = compact
    it=iter(r for r in records if r["record"] not in ("counter","header","plan"))
    result=controls(audit,it) if mode=="controls" else screen(path,audit,records,it)
    last=next(it)
    require(last["record"]=="summary" and last["complete"] and next(it,None) is None
            and last["executions"]==(108 if mode=="controls" else 219 if compact else 438),"incomplete log")
    if mode in ("screen", "compact"):
        require(last["arms"]==(21 if compact else 42) and last["input_pages_check"]["at_end"]["all_on_node"],"end placement")
    audit.report()
    if compact:
        emit("verdict", mode=mode, evidence="VALID", source=header["source"],
             event_set="R2", input_sha256=hashes[""], verdict="DIAGNOSTIC", **result)
        return
    latency={s:"REJECT" if any(v for (series,_),v in audit.misses.items() if series==s) else "PASS"
             for s in (["controls"] if mode=="controls" else ["primary","secondary"])}
    verdict=combine([latency.get("controls",latency.get("primary")),result.get("targets") or combine(result["primary"].values())])
    if audit.event_set == "R2":
        result["event_set"] = "R2"
        if mode == "screen":
            result["would_be"] = dict(primary=result["primary"], verdict=verdict)
            result["primary"] = verdict = "DIAGNOSTIC"
    emit("verdict",mode=mode,evidence="VALID",source=header["source"],latency=latency,
         input_sha256=hashes[""],
         verdict="DIAGNOSTIC" if header["source"]=="fake" else verdict,**result)


def main(mode,path):
    try:
        summarize(mode,path)
    except (ValueError,IndexError,KeyError,TypeError,StopIteration,ZeroDivisionError,OSError) as e:
        emit("verdict",mode=mode,evidence="INVALID",verdict="INVALID",
             reason=f"{type(e).__name__} {e}")
        return 1
    return 0


if __name__=="__main__":
    if sys.argv[1:2] == ["--c60"]:
        import replay_c60
        sys.exit(replay_c60.main(*sys.argv[2:]))
    if sys.argv[1:2] == ["--verify"]:
        try:
            args = sys.argv[2:]
            if args[:1] == ["--r2"]:
                verify(*args[1:], event_set="R2")
            else:
                verify(*args)
        except (OSError, ValueError, TypeError, KeyError) as error:
            sys.exit(f"Evidence verification failed: {error}")
    else:
        sys.exit(main(*sys.argv[1:]))
