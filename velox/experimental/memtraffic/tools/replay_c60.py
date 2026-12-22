"""Independent local C60 export v1 and trace verifier."""

import itertools
import json
import math
import re
import statistics as st
import struct
import sys
from bisect import bisect_left
from collections import defaultdict
from fractions import Fraction
from hashlib import sha256
from pathlib import Path

MASK = (1 << 64) - 1
EDGES = list(range(50, 1001, 50)) + [1250, 1500, 2000, 4000, 8000]
MODES = "GCDT"
DIGEST = 0x6DEE40B4F119A2A5


def check(ok, why):
    if not ok:
        raise ValueError(why)


def draw(pool, q, seed, label, vectors):
    state = seed
    for i in range(q):
        n = len(pool) - i
        while True:
            state = (state + 0x9E3779B97F4A7C15) & MASK
            z = ((state ^ (state >> 30)) * 0xBF58476D1CE4E5B9) & MASK
            z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
            x = z ^ (z >> 31)
            if x >= (1 << 64) % n:
                break
        j = i + x % n
        if i == 0:
            prefix = f"{label},{seed:016x},{x:016x},{n},{j},"
        pool[i], pool[j] = pool[j], pool[i]
    result = pool if label == "order" else pool[:q]
    if vectors is not None:
        vectors.append(prefix + " ".join(map(str, result)))
    return result


class Policy:
    def __init__(self, root):
        path = root / "ordinal-map.csv"
        check(
            sha256(path.read_bytes()).hexdigest()
            == "643fc25c6faacc42e8bb7f15c31383e7fd2dad49e68bcfd52295551832a5d845",
            "map",
        )
        self.groups = defaultdict(list)
        self.lookup = {}
        for line in path.read_text().splitlines()[1:]:
            p, o, m, n, c = map(int, line.split(","))
            self.groups[p, o, m, c].append(n)
            self.lookup[p, o, m, n] = (p, o, m, c)
        self.keys = sorted({k[:3] + (2,) for k in self.groups})
        self.strata = sorted(self.groups)
        vectors = ["label,seed_hex,first_word_hex,first_bound,first_index,result"]
        self.orders = [MODES]
        for seed in (6001, 6002):
            self.orders.extend(
                draw(
                    list(map("".join, itertools.permutations(MODES))),
                    23,
                    seed,
                    "order",
                    vectors,
                )
            )
        for b, r in [(-1, 0), (0, 0), (47, 7)]:
            self.select(b, r, vectors)
        check(
            ("\n".join(vectors) + "\n").encode() == (root / "vectors.csv").read_bytes(),
            "vectors",
        )

    def select(self, b, r, vectors=None):
        chosen = set()
        for k, pool in self.groups.items():
            label = "/".join(map(str, ("C60", b, r, *k)))
            seed = int.from_bytes(sha256(label.encode()).digest()[:8], "big")
            q = math.ceil(len(pool) / (64 if k[-1] else 32))
            chosen.update(
                k[:3] + (i,) for i in draw(pool.copy(), q, seed, label, vectors)
            )
        check(len(chosen) == 288, "quota")
        return chosen


def quantile(bins):
    n = sum(bins)
    check(n > 0, "empty")
    rank = (999 * n + 999) // 1000
    return rank, bisect_left(list(itertools.accumulate(bins)), rank)


def gate(bins):
    if sum(bins) != 110592:
        return "UNRESOLVED"
    return "PASS" if quantile(bins)[1] <= 19 else "FAIL"


def diagnostics(logs, orders, *, regime):
    check(type(regime) is bool, "explicit regime review required")
    if len(logs) != 48 or len(orders) != 48:
        return dict(score="UNRESOLVED", hold=True, reasons=["incomplete"])
    mu = st.mean(logs)
    width = 1.678 * st.stdev(logs) / math.sqrt(48)
    lo, hi = math.exp(mu - width), math.exp(mu + width)
    reasons = ["regime"] if regime else []

    def screen(name, limit, compute):
        try:
            value = compute()
            if not math.isfinite(value):
                raise st.StatisticsError()
        except st.StatisticsError:
            reasons.append("undefined " + name)
            return None
        if abs(value) >= limit:
            reasons.append(name)
        return value

    def contrast(pred):
        a, b = [], []
        for i, (x, s) in enumerate(zip(logs, orders)):
            (a if pred(i, s) else b).append(x)
        return abs(st.mean(a) - st.mean(b))

    def spread():
        positions = [
            st.mean(x for x, s in zip(logs, orders) if s[i] == "D") for i in range(4)
        ]
        return max(positions) - min(positions)

    delta = [
        screen("cycle", 0.01, lambda: contrast(lambda i, s: i < 24)),
        screen(
            "order", 0.01, lambda: contrast(lambda i, s: s.index("D") < s.index("G"))
        ),
        screen("TD", 0.01, lambda: contrast(lambda i, s: "TD" in s)),
        screen("position", 0.01, spread),
    ]
    sd = st.pstdev(logs)
    lag = screen("lag", 0.30, lambda: st.correlation(logs[:-1], logs[1:]) if sd else 0)
    skew = screen(
        "skew", 1, lambda: st.mean(((x - mu) / sd) ** 3 for x in logs) if sd else 0
    )
    score = (
        "FAIL" if lo > 1.03 else "PASS" if hi <= 1.03 and not reasons else "UNRESOLVED"
    )
    return dict(
        score=score,
        hold=bool(reasons),
        reasons=reasons,
        limits=[lo, hi],
        lag=lag,
        skew=skew,
        cycle_order_TD_position=delta,
    )


def weighted_cdf(groups, rows, j):
    """Eligible population sensitivity only. Use exact fractions at p99.9."""
    cdf = [Fraction(0)] * 26
    check(sum(map(len, groups.values())) == 7536, "eligible population")
    for k, pool in groups.items():
        row = rows[k]
        n = row[j]
        check(n > 0 and sum(row[j + 5 : j + 31]) == n, "weighted requests")
        weight = Fraction(len(pool), 7536 * n)
        for i, count in enumerate(itertools.accumulate(row[j + 5 : j + 31])):
            cdf[i] += weight * count
    check(cdf[-1] == 1, "weighted mass")
    return dict(
        edges_ns=EDGES + [">8000"],
        cdf=list(map(float, cdf)),
        F1000=float(cdf[19]),
        p999_index=bisect_left(cdf, Fraction(999, 1000)),
    )


def twin(a, b):
    diff = st.median(quantile(y)[1] - quantile(x)[1] for x, y in zip(a, b))
    counts = [sum(sum(h[20:]) for h in mode) for mode in (a, b)]
    return dict(
        median=diff,
        misses=counts,
        review=abs(diff) > 1 or (counts[0] <= 110) != (counts[1] <= 110),
    )


def plus(dst, src):
    for j, x in enumerate(src):
        dst[j] = max(dst[j], x) if j in (11, 42) else dst[j] + x


def decode(raw, task, policy):
    mode = task["mode"]
    head = struct.unpack_from("<7Q32sQQ", raw)
    i = task["task"]
    check(
        head[:7] == (1, ord(mode), i, i, 93120, 1, DIGEST) and head[8:] == (71, 80),
        "header",
    )
    check(
        sha256(raw).hexdigest() == task["hash"] and task["length"] == len(raw) == 93120,
        "receipt",
    )
    if mode == "C":
        check(head[7] == sha256(bytes(7536)).digest(), "C digest")
    rows = {}
    totals = {k: [0] * 69 for k in policy.keys}
    for k, v in zip(
        policy.keys + policy.strata,
        struct.iter_unpack("<7Q16s16s16s16s62Q", raw[104:]),
        strict=True,
    ):
        check(v[:4] == k, "export order")
        row = (
            list(v[4:7])
            + [int.from_bytes(x, "little", signed=True) for x in v[7:11]]
            + list(v[11:])
        )
        rows[k] = row
        if k[-1] == 2:
            continue
        n = len(policy.groups[k])
        pairs = 0 if mode == "C" else math.ceil(n / (64 if k[-1] else 32))
        check(row[0] == n and row[2] == pairs and min(row) >= 0, "counts")
        if mode == "C":
            check(not any(row[2:]), "C sampling")
        for j in (7, 38):
            req, comm, retries, late, mx = row[j : j + 5]
            bins = row[j + 5 : j + 31]
            check(
                req == comm == pairs == sum(bins)
                and retries <= 28 * pairs
                and late == sum(bins[20:]),
                "lost records",
            )
            if pairs:
                check(
                    bisect_left(EDGES, mx) == max(i for i, v in enumerate(bins) if v),
                    "max",
                )
        plus(totals[k[:3] + (2,)], row)
    check(all(rows[k] == x for k, x in totals.items()), "key totals")
    return head[7], {k: rows[k] for k in policy.strata}


class LiveGroup:
    """One pinned group lifetime. Never compare counts between tasks."""

    def __init__(self, ids):
        check(
            isinstance(ids, list)
            and len(ids) == 4
            and all(type(i) is int and 0 < i <= MASK for i in ids)
            and len(set(ids)) == 4
            and ids != [1, 2, 3, 4],
            "perf IDs",
        )
        self.ids = ids
        self.mapping = {}
        self.last = [0] * 4
        self.metadata = [None] * 4
        self.enabled = [0] * 4
        self.raw = [0] * 4
        self.direct_time = self.end = 0

    def slot(self, i, seq, index, width, retry, cap, offset, en, run, raw, value):
        check(
            all(
                type(x) is int and 0 <= x <= MASK
                for x in (seq, index, width, retry, offset, en, run, raw, value)
            )
            and seq < 2**32
            and not seq % 2
            and retry < 8,
            "seqlock",
        )
        check(type(cap) is int and cap == 1, "cap_user_rdpmc")
        check(
            0 < index < 2**32
            and 1 <= width <= 64
            and self.mapping.setdefault(i, (index, width)) == (index, width)
            and len({x[0] for x in self.mapping.values()}) == len(self.mapping),
            "index or width",
        )
        check(en == run >= self.enabled[i], "enabled/running")
        previous = self.metadata[i]
        current = seq, offset, en, run
        if previous is not None:
            check(0 <= seq - previous[0] < 1 << 31, "seqlock reversal or wrap")
            check(
                seq != previous[0] or current == previous,
                "metadata without seqlock update",
            )
        self.metadata[i] = current
        sign = 1 << (width - 1)
        masked = raw & (2 * sign - 1)
        check(masked >= self.raw[i], "raw counter wrapped or reversed")
        self.raw[i] = masked
        signed = (masked ^ sign) - sign
        check((signed + offset) & MASK == value >= self.last[i], "raw reconstruction")
        self.enabled[i], self.last[i] = en, value

    def snapshot(self, snap):
        begin, end, ns, *slots = snap
        check(
            all(type(x) is int and 0 < x <= MASK for x in (begin, end, ns))
            and self.end <= begin < end
            and end - begin == ns
            and len(slots) == 4,
            "snapshot timing",
        )
        self.end = end
        for i, slot in enumerate(slots):
            ident, seq, index, cap, width, offset, en, run, raw, value, retry, error = (
                slot
            )
            check(
                type(ident) is int
                and ident == self.ids[i]
                and error == ""
                and cap is True
                and type(offset) is int
                and -(1 << 63) <= offset < 1 << 63,
                "snapshot ID or capability",
            )
            self.slot(
                i,
                seq,
                index,
                width,
                retry,
                int(cap),
                offset & MASK,
                en,
                run,
                raw,
                value,
            )
        return self.last.copy()

    def bracket(self, packet, evidence):
        cpu, a, b = evidence
        begin, end, size, err, nr, en, run, *data = packet
        check(
            cpu == 2
            and len(packet) == 15
            and all(type(x) is int and 0 <= x <= MASK for x in packet)
            and a[1] <= begin < end <= b[0]
            and (size, err, nr) == (88, 0, 4)
            and en == run > self.direct_time
            and data[1::2] == self.ids,
            "direct read",
        )
        lo = self.snapshot(a)
        check(self.enabled[0] <= en, "leader page ahead of direct read")
        hi = self.snapshot(b)
        check(all(x <= z <= y for x, z, y in zip(lo, data[::2], hi)), "direct bracket")
        self.direct_time = en

    def finish(self, task, rows):
        self.bracket(task["after"], task["checks"][1])
        check(self.end <= task["raw_end"], "final snapshot")
        for i in range(4):
            delta = task["after"][7 + 2 * i] - task["before"][7 + 2 * i]
            check(
                0 <= sum(r[i + 3] for r in rows.values()) <= delta, "direct containment"
            )


def source_domain(records, tasks):
    header = records[0]
    source = tasks[0]["clock"]
    check(
        source in ("script", "rehearsal", "live")
        and all(t["clock"] == source for t in tasks),
        "mixed source",
    )
    live = source == "live"
    check(
        (header["source"], header["event_set"])
        == (("r2", "R2") if live else ("fake", "fake R2")),
        "source",
    )
    check(header["clock_note"] == f"RAW wall, {source} service", "header clock")
    check(
        sum(r["record"] == "header" for r in records) == 1
        and not any(
            r["record"] == "counter" or (not live and r["record"] == "c60_regime")
            for r in records
        ),
        "mixed acquisition",
    )
    seen = set()
    for t in tasks:
        if live and t["mode"] in "DT":
            ids = LiveGroup(t.get("perf_ids")).ids
            check(
                not seen.intersection(ids) and len(t["checks"]) == 2, "group lifetime"
            )
            seen.update(ids)
        else:
            check(
                not {"checks", "perf_ids", "tid"}.intersection(t),
                "unexpected live data",
            )
    return source


def sibling_ids(spec):
    """Parse Linux thread_siblings_list, including the measured CPU."""
    cpus = set()
    for part in spec.split(","):
        check(re.fullmatch(r"[0-9]+(-[0-9]+)?", part), "CPU list")
        bounds = list(map(int, part.split("-")))
        check(bounds[0] <= bounds[-1] < 65536, "CPU range")
        for cpu in range(bounds[0], bounds[-1] + 1):
            check(cpu not in cpus, "duplicate CPU")
            cpus.add(cpu)
    check(2 in cpus, "missing CPU 2")
    return sorted(cpus - {2})


def observe(binary, devices=Path("/sys/devices/system")):
    cpu = devices / "cpu"
    spec = (cpu / "cpu2/topology/thread_siblings_list").read_text().strip()
    online = {
        str(i): (cpu / f"cpu{i}/online").read_text().strip() for i in sibling_ids(spec)
    }
    source = (
        (devices / "clocksource/clocksource0/current_clocksource").read_text().strip()
    )
    with Path(binary).open("rb") as stream:
        digest = sha256()
        for block in iter(lambda: stream.read(1024**2), b""):
            digest.update(block)
    return dict(
        thread_siblings_list=spec,
        online=online,
        clocksource=source,
        binary=digest.hexdigest(),
    )


def external_environment(path, records):
    """Require independent, reviewed allocation evidence even for CPU 2 alone."""

    def read(suffix):
        return json.loads(Path(f"{path}.{suffix}.json").read_text())

    def parse(r):
        ids = sibling_ids(r["thread_siblings_list"])
        online = r["online"]
        check(
            set(online) == set(map(str, ids))
            and all(v in ("0", "1") for v in online.values()),
            "sibling state",
        )
        check(
            re.fullmatch("[0-9a-f]{64}", r["binary"])
            and re.fullmatch(r"[A-Za-z0-9_.-]+", r["clocksource"]),
            "external fields",
        )
        return [[i, online[str(i)]] for i in ids], r["clocksource"], r["binary"]

    try:
        approved = read("approved")
        check(
            isinstance(approved["allocation"], str) and approved["allocation"].strip(),
            "allocation reference",
        )
        expected = parse(approved)
        for phase in ("pre", "post"):
            check(
                parse(read(phase)) == expected,
                phase + " observation differs from approval",
            )
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        raise ValueError("UNRESOLVED external environment " + str(e)) from e
    siblings, clocksource, binary = expected
    check(
        records[0].get("measured_cpu_siblings") == [i for i, _ in siblings],
        "UNRESOLVED allocated topology differs from header",
    )
    for r in records:
        if r["record"] == "c60_regime":
            check(
                r.get("siblings") == siblings
                and r.get("clocksource") == clocksource
                and r.get("binary") == binary,
                "UNRESOLVED checkpoint differs from approval",
            )
    return sum(v == "1" for _, v in siblings)


def live_acquisition(header, summary, tasks, online):
    """Cross-check the actual capture against the fixed serial SF1 design."""
    for key, expected in dict(
        package=0,
        measured_cpu_package=0,
        query=3,
        statement=1,
        statement_id="03.1",
        execution_mode="serial",
        num_counters=4,
        num_imcs=0,
    ).items():
        check(key in header, "UNRESOLVED missing " + key)
        check(type(header[key]) is type(expected) and header[key] == expected, key)

    # These lengths belong to the three SHA-256 pins in audit_cell.
    sizes = {v["table"]: v["bytes"] for v in header["input_files"]}
    check(
        sizes == {"date_dim": 1813830, "item": 1738219, "store_sales": 137764704}
        and all(type(x) is int for x in sizes.values())
        and header["input_bytes"] == sum(sizes.values()),
        "SF1 file lengths",
    )

    def coverage(step):
        return sum((n + step - 1) // step for n in sizes.values())

    full, sampled = coverage(4096), coverage(1 << 20)
    for row, field in (
        (header, "at_start"),
        (summary, "at_start"),
        (summary, "at_end"),
    ):
        pages = (row.get("input_pages_check") or {}).get(field)
        check(pages is not None, "UNRESOLVED missing full page check " + field)
        check(
            pages["all_on_node"] is True
            and type(pages["node"]) is int
            and pages["node"] == 0
            and type(pages["pages"]) is int
            and pages["pages"] == full,
            "full page check " + field,
        )

    previous = {"thread_cpu": 0, "process_cpu": 0}
    for t in tasks:
        for key in previous:
            start, end = t[key]
            check(previous[key] <= start, "discontinuous " + key)
            previous[key] = end
        for field in ("placement_before", "placement_after"):
            p = t[field]
            check(
                p["pages_checked"] == p["pages_on_node"] == sampled,
                "sampled page coverage",
            )
        activity = t.get("cpu_activity")
        check(activity is not None, "UNRESOLVED missing CPU activity")
        check(activity.get("unit") == "jiffies of /proc/stat", "activity unit")
        for key, n in (("measured_cpu", 1), ("measured_cpu_sibling", online)):
            a = activity.get(key)
            if not n:
                check(a is None, "unexpected sibling activity")
                continue
            check(a is not None, "UNRESOLVED missing " + key + " activity")
            busy = ("user", "nice", "system", "irq", "softirq", "steal")
            check(
                all(
                    type(a.get(k)) is int and 0 <= a[k] <= MASK
                    for k in (*busy, "idle", "iowait", "busy", "cpus")
                )
                and a["cpus"] == n
                and a["busy"] == sum(a[k] for k in busy),
                "invalid " + key + " activity",
            )


def regime_evidence(records, tasks, declared, mappings=()):
    from summarize_rdpmc import R2_EVENTS

    samples = [r for r in records if r["record"] == "c60_regime"]
    expected = [[i, *event] for i, event in enumerate(R2_EVENTS)]
    header = records[0]
    issues = set()
    if len(mappings) > 1:
        issues.add("counter placement")
    siblings = header["measured_cpu_siblings"]
    inputs = {f["table"]: f["sha256"] for f in header["input_files"]}
    pages = {
        t[f]["pages_checked"]
        for t in tasks
        for f in ("placement_before", "placement_after")
    }
    tids = {t["tid"] for t in tasks if t["mode"] in "DT"}
    ledgers = defaultdict(list)
    bounds = {}
    for t in tasks:
        b = t["block"]
        if t["mode"] in "DT":
            ledgers[b].append([t["task"], t["perf_ids"]])
        bounds.setdefault(b, [t["raw_begin"], None])[1] = t["raw_end"]

    # Only checkpoint fields may be classified as missing here. In particular
    # no untrusted slots or trace bytes are decoded by this handler.
    try:
        check(
            [s["block"] for s in samples] == list(range(-2, 49)),
            "UNRESOLVED missing regime checkpoints",
        )
        initial = samples[0]
        for s in samples:
            b = s["block"]
            groups = ledgers[b]
            check(s["groups"] == groups, "regime perf IDs")
            check(
                s["events"] == expected
                and all(
                    type(v) is int
                    for i, _, config, mask in s["events"]
                    for v in (i, config, mask)
                ),
                "event mapping",
            )
            if not (
                type(s["raw"]) is int
                and 0 < s["raw"] <= MASK
                and (b == -2 or samples[b + 1]["raw"] < s["raw"])
                and (
                    b not in bounds
                    or samples[b + 1]["raw"] <= bounds[b][0]
                    and bounds[b][1] <= s["raw"]
                )
            ):
                issues.add("checkpoint timing")
            p = s["placement"]
            if not (
                p["cpu"] == 2
                and p["affinity"] == [2]
                and s["node"] == 0
                and p["pages_checked"] == p["pages_on_node"] > 0
                and (not pages or pages == {p["pages_checked"]})
                and [v[0] for v in s["siblings"]] == siblings
                and all(v[1] in ("0", "1") for v in s["siblings"])
                and type(s["migrations"]) is int
                and s["migrations"] >= 0
                and type(s["tid"]) is int
                and s["tid"] > 0
                and (not tids or tids == {s["tid"]})
            ):
                issues.add("placement")
            if not (s["clock"] == "CLOCK_MONOTONIC_RAW" and s["clocksource"].strip()):
                issues.add("clock")
            if not (
                re.fullmatch("[0-9a-f]{64}", s["binary"])
                and s["binary"] != "0" * 64
                and s["inputs"] == inputs
            ):
                issues.add("configuration")
            for key in (
                "placement",
                "node",
                "siblings",
                "migrations",
                "tid",
                "clock",
                "clocksource",
                "binary",
                "inputs",
            ):
                if s[key] != initial[key]:
                    issues.add(key)
    except (KeyError, IndexError, TypeError, AttributeError) as e:
        raise ValueError("UNRESOLVED missing regime evidence " + str(e)) from e
    if bool(issues) != declared:
        issues.add("regime declaration")
    return sorted(issues)


def trace(stream, policy, chosen, rows, sequence, task, group=None):
    calls = struct.iter_unpack("<11Q", stream.read(7536 * 88))
    packets = iter(struct.iter_unpack("<44Q", stream.read(576 * 352)))
    actual = {k: [0] * 69 for k in policy.strata}
    digest = 14695981039346656037
    seen = defaultdict(int)
    order = []
    scripted = task["clock"] == "script"
    previous = group.end if group else (100 if scripted else task["before"][1])
    errors = callbacks = 0
    last = [0] * 4
    tick = 2
    for p, o, m, n, bit, a, start, b, c, stop, d in calls:
        key = p, o, m, n
        order.append(key)
        k = policy.lookup[key]
        check(n == seen[key[:3]] and bit == int(key in chosen), "ordinal or selection")
        seen[key[:3]] += 1
        if not sequence:
            for tag in (1, 2):
                for word in (tag, 4294967295, 0, p, o, m, n, 0):
                    digest = ((digest ^ word) * 1099511628211) & MASK
        check(0 < a and previous <= a and a <= start <= b <= c <= stop <= d, "callback")
        if scripted:
            expected = previous + 40 + 160 * bit
            check(
                (a, start, b, c, stop, d)
                == (
                    previous,
                    expected,
                    expected,
                    expected,
                    expected + 40,
                    expected + 40 + 160 * bit,
                ),
                "script callback",
            )
        else:
            limit = task["checks"][1][1][0] if group else task["after"][0]
            check(d <= limit, "callback containment")
        previous = d
        callbacks += b - a + d - c
        errors += int((stop - start >= 1000) != bool(k[3]))
        row = actual[k]
        row[0] += 1
        row[1] += stop - start
        if bit:
            row[2] += 1
            for j, lo, hi in ((7, a, start), (38, stop, d)):
                packet = next(packets)
                tick += 1
                t0, t1, s0, s1 = packet[:4]
                check(lo <= t0 <= s0 < s1 <= t1 <= hi, "service bounds")
                if scripted:
                    check(
                        (t0, s0, s1, t1) == tuple(lo + x for x in (40, 80, 120, 160)),
                        "script service bounds",
                    )
                ns = t1 - t0
                row[j] += 1
                row[j + 1] += 1
                row[j + 3] += ns > 1000
                row[j + 4] = max(row[j + 4], ns)
                row[j + 5 + bisect_left(EDGES, ns)] += 1
                for i in range(4):
                    off = 4 + 10 * i
                    seq, index, width, retry, cap, offset, en, run, raw, value = packet[
                        off : off + 10
                    ]
                    if group:
                        check(
                            not (
                                seq == offset == 0
                                and en == tick
                                and raw == value == tick * (i + 1)
                            ),
                            "fake slot in live trace",
                        )
                        group.slot(i, *packet[off : off + 10])
                    else:
                        check(
                            not seq % 2
                            and index == i + 1
                            and width == 48
                            and retry < 8
                            and cap == 1
                            and en == run
                            and en > 0,
                            "slot",
                        )
                        check(
                            en == tick
                            and raw == value == tick * (i + 1)
                            and offset == 0,
                            "fake containment",
                        )
                        signed = (raw + (1 << 47)) % (1 << 48) - (1 << 47)
                        check((signed + offset) & MASK == value >= last[i], "value")
                        last[i] = value
                    row[j + 2] += retry
                    row[3 + i] += value if j == 38 else -value
    check(
        next(packets, None) is None and len(order) == 7536 and actual == rows,
        "trace reduction",
    )
    check(order == sequence if sequence else digest == DIGEST, "identity")
    return order, errors, callbacks


def endpoint(blocks):
    bins = list(map(sum, zip(*blocks)))
    rank, idx = quantile(bins)
    loo = []
    for b in blocks:
        sub = [x - y for x, y in zip(bins, b)]
        loo.append([quantile(sub)[1], sum(sub[20:])])
    return dict(
        score=gate(bins),
        rank=rank,
        index=idx,
        misses=sum(bins[20:]),
        bins=bins,
        blocks=[
            dict(
                cdf=list(itertools.accumulate(h)),
                index=quantile(h)[1],
                misses=sum(h[20:]),
            )
            for h in blocks
        ],
        leave_one_out=loo,
    )


def decision(wall, endpoints, flags):
    if any(flags) or "UNRESOLVED" in [wall, *endpoints]:
        return "UNRESOLVED"
    return "FAIL" if "FAIL" in [wall, *endpoints] else "PASS"


def ordinal_map(prefix):
    """Reconstruct frozen classes using only the twelve C39 M repetitions."""
    with prefix.open() as src:
        arms = {
            r["first_execution"]: r["block"]
            for r in map(json.loads, src)
            if r["record"] == "arm"
            and r["mode"] == "M"
            and r["block"] >= 0
            and r["repeats"] == 1
        }
    check(sorted(arms.values()) == list(range(12)), "C39 blocks")
    times = defaultdict(dict)
    with Path(str(prefix) + ".calls").open() as src:
        for r in map(json.loads, src):
            if r[0] not in arms:
                continue
            key = (r[9], *r[12:15])
            check(
                r[4] == 0
                and r[7:9] == [4294967295, 0]
                and not any(r[15:18])
                and r[0] not in times[key],
                "C39 identity",
            )
            gap = r[19][0] - r[18][3]
            check(gap >= 0, "C39 gap")
            times[key][r[0]] = gap
    check(
        len(times) == 7536 and all(len(v) == 12 for v in times.values()),
        "C39 completeness",
    )
    yield "pipeline,op,method,ordinal,class"
    for key, v in sorted(times.items()):
        yield ",".join(map(str, (*key, int(st.median(v.values()) >= 1000))))


def audit_task(task, mode, previous):
    begin, end = task["raw_begin"], task["raw_end"]
    check(
        all(type(x) is int and 0 < x <= MASK for x in (begin, end, task["wall"]))
        and previous <= begin < end
        and end - begin == task["wall"],
        "RAW wall",
    )
    for key in ("thread", "process"):
        pair = task[key + "_cpu"]
        delta = task[key + "_cpu_ns"]
        check(
            len(pair) == 2
            and all(type(x) is int and 0 < x <= MASK for x in pair)
            and type(delta) is int
            and pair[1] - pair[0] == delta > 0,
            "CPU samples",
        )
        faults = task.get(key + "_faults", [])
        check(
            len(faults) == 2 and all(type(x) is int and 0 <= x <= MASK for x in faults),
            "faults",
        )
    if mode in "DT":
        a, b = task["before"], task["after"]
        check(
            all(type(x) is int for x in a + b)
            and begin <= a[0] < a[1] <= b[0] < b[1] <= end,
            "packet containment",
        )
    check(
        task["result_rows"] == 38
        and task["ordered"]
        == "87070d6c20497ea5578c0156822f73d4f1c3b669184d79e638eda1280709f6f8"
        and task["multiset"]
        == "69d56e039ab81f3f6e695e66ddc3fe29a130542543f62799b4a8ac54e65bea02",
        "result",
    )
    for field in ("placement_before", "placement_after"):
        place = task[field]
        check(
            place["cpu"] == 2
            and place["affinity"] == [2]
            and place["pages_checked"] == place["pages_on_node"] > 0,
            "placement",
        )
    check(task["process_cpu_ns"] > 0 and task["thread_cpu_ns"] > 0, "cpu")
    if mode in "DT" and task["clock"] == "live":
        group = LiveGroup(task["perf_ids"])
        group.end = begin
        group.bracket(task["before"], task["checks"][0])
        return group
    for field, tick in (("before", 1), ("after", 579)):
        packet = task[field]
        if mode in "DT":
            check(
                0 < packet[0] < packet[1]
                and packet[2:]
                == [
                    88,
                    0,
                    4,
                    tick,
                    tick,
                    tick,
                    1,
                    2 * tick,
                    2,
                    3 * tick,
                    3,
                    4 * tick,
                    4,
                ],
                "fake group",
            )
        else:
            check(packet == [0] * 15, "unexpected group")


def audit_cell(records, policy):
    header = records[0]
    check(
        header["metadata"]
        == [
            ["2", "TableScan"],
            ["3", "HashProbe"],
            ["4", "HashProbe"],
            ["5", "Aggregation"],
            ["6", "FilterProject"],
            ["7", "TopN"],
            ["0", "TableScan"],
            ["3", "HashBuild"],
            ["1", "TableScan"],
            ["4", "HashBuild"],
        ],
        "plan join",
    )
    check(
        header["input"] == "memory"
        and not header["data_cache"]
        and header["measured_cpu"] == 2
        and header["node"] == 0,
        "configuration",
    )
    check(
        header["schema"] == 60
        and header["design"] == "C60"
        and (header["source"], header["event_set"])
        in (("fake", "fake R2"), ("r2", "R2"))
        and header["block_orders"] == policy.orders
        and header["block_seed"] == [6001, 6002]
        and header["plan_fingerprint"]
        == "b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d",
        "header",
    )
    check(
        len(header["input_files"]) == 3
        and {x["table"]: x["sha256"] for x in header["input_files"]}
        == {
            "date_dim": "c4979cea2bb0da8fcdb80cfc1dc767a6053dabe1b5a86f8495875e965009351c",
            "item": "d85d22763ee74f5477fc3d36561a96749d61f714fb1562653ec061c56ecc349b",
            "store_sales": "b287e4ff83589075fcedbfa93ca9b6a1338b660691e02cad112656cb15d9f6f7",
        },
        "SF1",
    )
    arms = [r for r in records if r["record"] == "c60_arm"]
    check(
        [(r["block"], r["mode"]) for r in arms]
        == [(b - 1, m) for b, order in enumerate(policy.orders) for m in order],
        "arm schedule",
    )
    for r in arms:
        for name in ("interrupts", "softirqs"):
            check(min(r["cpu2"][name].values()) >= 0, "interrupts")
    summary = records[-1]
    check(
        summary["record"] == "summary"
        and summary["complete"]
        and summary["executions"] == 1568
        and summary["arms"] == 196
        and summary["executions_by_mode"] == dict.fromkeys(MODES, 392),
        "summary",
    )


def replay(path, root, *, regime):
    policy = Policy(root)
    records = [json.loads(x) for x in path.read_text().splitlines()]
    check(not any(x["record"] == "c60_invalid" for x in records), "c60_invalid")
    for x in records:
        if x["record"] == "failure":
            raise ValueError(x.get("status", "INVALID") + " " + x["reason"])
    tasks = [x for x in records if x["record"] == "c60"]
    check(len(tasks) == 1568, "incomplete blocks")
    audit_cell(records, policy)
    source = source_domain(records, tasks)
    live = source == "live"
    mappings = set()
    previous = 0
    hist = {(m, j): [[0] * 26 for _ in range(48)] for m in "DT" for j in range(2)}
    totals = {m: {k: [0] * 69 for k in policy.strata} for m in "CDT"}
    walls = [dict.fromkeys(MODES, 0) for _ in range(48)]
    sequence = []
    errors = callbacks = 0
    twins = {}
    with Path(str(path) + ".bin").open("rb") as stream:
        for i, task in enumerate(tasks):
            b = i // 32 - 1
            r = i % 8
            mode = policy.orders[b + 1][i // 8 % 4]
            check(
                (
                    task["task"],
                    task["block"],
                    task["repeat"],
                    task["mode"],
                    task["clock"],
                )
                == (i + 1, b, r, mode, source)
                and type(task["wall"]) is int
                and task["wall"] > 0,
                "schedule",
            )
            group = audit_task(task, mode, previous)
            previous = task["raw_end"]
            if b >= 0:
                walls[b][mode] += (task["raw_end"] - task["raw_begin"]) / 8
            if mode == "G":
                check(task["length"] == 0 and not task["hash"], "G export")
                continue
            digest, rows = decode(stream.read(93120), task, policy)
            if mode == "T":
                chosen = policy.select(b, r)
                sequence, err, cb = trace(
                    stream, policy, chosen, rows, sequence, task, group
                )
                check(
                    sha256(bytes(key in chosen for key in sequence)).digest() == digest,
                    "selection digest",
                )
                if b >= 0:
                    errors += err
                    callbacks += cb
            if group:
                group.finish(task, rows)
                mappings.add(tuple(group.mapping[i] for i in range(4)))
            if mode != "C":
                other = twins.pop((b, r), None)
                if other is None:
                    twins[b, r] = digest, rows
                else:
                    check(
                        other[0] == digest and (source != "script" or other[1] == rows),
                        "twin parity",
                    )
            if b >= 0:
                for k, row in rows.items():
                    plus(totals[mode][k], row)
                    if mode != "C":
                        for j, offset in enumerate((12, 43)):
                            h = hist[mode, j][b]
                            for z, x in enumerate(row[offset : offset + 26]):
                                h[z] += x
        check(not twins and not stream.read(1), "extra bytes")
    if live:
        declared = "changed" if regime else "stable"
        issues = regime_evidence(records, tasks, regime, mappings)
        online = external_environment(path, records)
        live_acquisition(records[0], records[-1], tasks, online)
        regime = bool(issues)
    ratios = {a + "/" + b: [x[a] / x[b] for x in walls] for a, b in ("DG", "CG", "DC")}
    estimates = {
        k: diagnostics(list(map(math.log, x)), policy.orders[1:], regime=regime)
        for k, x in ratios.items()
    }
    wall = estimates["D/G"]
    operators = sorted({k[:2] for k in policy.keys})
    labels = dict(zip(operators, records[0]["metadata"], strict=True))
    plan = {str(k): labels[k[:2]] for k in policy.keys}
    endpoints = {m: [endpoint(hist[m, j]) for j in range(2)] for m in "DT"}
    flags = [twin(hist["D", j], hist["T", j]) for j in range(2)]
    sensitivity = {
        m: [weighted_cdf(policy.groups, totals[m], j) for j in (7, 38)] for m in "DT"
    }
    result = dict(
        source=source,
        verdict="LOCAL ONLY",
        tasks=len(tasks),
        orders=policy.orders,
        ns=walls,
        ratios=ratios,
        plan=plan,
        limits={k: v.get("limits") for k, v in estimates.items()},
        geomean={k: st.geometric_mean(v) for k, v in ratios.items()},
        pooled=sum(x["D"] for x in walls) / sum(x["G"] for x in walls),
        diagnostics=wall,
        endpoints=endpoints,
        twins=flags,
        eligible_weighted_sensitivity=sensitivity,
        regime_change=regime,
        simulated=decision(
            wall["score"],
            [x["score"] for x in endpoints["D"]],
            [x["review"] for x in flags],
        ),
        prediction_errors=errors,
        callback_ns=callbacks,
        strata={m: {str(k): v for k, v in a.items()} for m, a in totals.items()},
    )
    if live:
        result["regime_change"] = bool(set(issues) - {"regime declaration"})
        result["regime_issues"] = issues
        result["regime_declared"] = declared
        score = result.pop("simulated")
        result["verdict"] = "UNRESOLVED" if issues else score
    return result


def main(path, root, *review):
    try:
        check(
            review in (("--regime=changed",), ("--regime=stable",)),
            "UNRESOLVED specify --regime=changed or --regime=stable",
        )
        print(
            json.dumps(
                replay(Path(path), Path(root), regime=review[0] == "--regime=changed"),
                allow_nan=False,
            )
        )
    except (
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        StopIteration,
        struct.error,
        OSError,
        AttributeError,
        OverflowError,
    ) as e:
        print(
            json.dumps(
                dict(
                    verdict=(
                        "UNRESOLVED"
                        if str(e) == "incomplete blocks"
                        or str(e).startswith("UNRESOLVED")
                        else "INVALID"
                    ),
                    error=str(e),
                )
            )
        )
        return 1
    return 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["--observe"]:
        print(json.dumps(observe(sys.argv[2])))
    elif sys.argv[1:2] == ["--ordinal-map"]:
        for line in ordinal_map(Path(sys.argv[2])):
            print(line)
    else:
        sys.exit(main(*sys.argv[1:]))
