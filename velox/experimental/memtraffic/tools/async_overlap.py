"""Offline estimate. No access to reference counts or synchronous endpoints."""
from bisect import bisect_left, bisect_right
from math import isclose


def leaves(calls):
    """Return exclusive spans, rejecting crossed and backward endpoints."""
    stack, spans = [], []
    last = 0
    for i, c in enumerate(calls):
        a, b = c["start"], c["end"]
        if a < last or b < a:
            raise ValueError("backward marker")
        while stack and stack[-1][0] <= a:
            end, owner = stack.pop()
            if end > last:
                spans.append((last, end, owner))
            last = end
        if stack:
            if b > stack[-1][0]:
                raise ValueError("crossing calls")
            if a > last:
                spans.append((last, a, stack[-1][1]))
        stack.append((b, i))
        last = a
    while stack:
        end, owner = stack.pop()
        if end > last:
            spans.append((last, end, owner))
        last = end
    return spans


def validate(sweeps, cpu=4):
    """Return per-row health and per-interval eligibility, preserving losses."""
    health, eligible = [], []
    prev = None
    for pub, core, boxes, seq in sweeps:
        good = core == cpu and len(boxes) == 8
        clock = 0
        for begin, finish, r, w, en, run, err in boxes:
            good &= clock <= begin < finish and not err and en == run > 0
            clock = finish
        good &= clock <= pub
        contiguous = False
        if prev:
            contiguous = seq == prev[3]+1
            good &= seq > prev[3] and boxes[0][0] >= prev[0]
            if contiguous and all(not b[6] for b in prev[2]):
                for x, y in zip(prev[2], boxes):
                    good &= (y[2] >= x[2] and y[3] >= x[3] and
                             y[4]-x[4] == y[5]-x[5] > 0)
        eligible.append(bool(contiguous and health[-1] and good))
        health.append(bool(good))
        prev = pub, core, boxes, seq
    return health, eligible


def estimate(calls, sweeps, start, end, cpu=4, polling=True):
    """Sweeps contain (published, cpu, [(begin,end,r,w,en,run,err), ...], sequence)."""
    if end < start or any(c["start"] < start or c["end"] > end for c in calls):
        raise ValueError("marker outside drain")
    health, eligible = validate(sweeps, cpu)
    unsafe = any(s[2][0][0] < prev[0] or s[0] < s[2][-1][1]
                 for prev, s in zip(sweeps, sweeps[1:]))
    if unsafe or any(any(x[1] > y[0] for x, y in zip(b,b[1:])) or
                     any(x[1] <= x[0] for x in b) or p < b[-1][1]
                     for p, _, b, _ in sweeps):
        raise ValueError("unordered clocks")
    spans = leaves(calls)
    pub = [s[0] for s in sweeps]
    starts = [s[2][0][0] for s in sweeps]
    finishes = [s[2][-1][1] for s in sweeps]
    ages, oldest = [], []
    valid_starts = [a for a, ok in zip(starts, health) if ok]
    valid_indices = [j for j,ok in enumerate(health) if ok]
    usable = [pub[j] for j in valid_indices]
    for c in calls:
        c.update(assigned=[0., 0.], body_ns=0, covered_box_ns=0,
                 unresolved=False, uncovered=True, reconstructed=[])
        for t in (c["start"], c["end"]):
            j = bisect_left(pub,t)-1
            tie = j+1<len(pub) and pub[j+1]==t
            raw = bisect_right(finishes,t)-1
            k = bisect_left(usable,t)-1
            state = dict(ambiguous_tie=tie, tied_sequence=sweeps[j+1][3] if tie else None,
                         raw_sequence=sweeps[raw][3] if raw>=0 else None,
                         sequence=sweeps[j][3] if j>=0 else None,
                         publication=pub[j] if j>=0 else None,
                         status=("published" if health[j] else "invalid") if j>=0
                         else ("pending" if polling else "off"))
            if k>=0:
                u = valid_indices[k]
                ages.append(t-finishes[u])
                oldest.append(t-starts[u])
                state.update(usable=sweeps[u][3], usable_pub=pub[u],
                             age=ages[-1], oldest=oldest[-1])
            c["reconstructed"].append(state)
        for key, clock in (("physical",finishes),("publications",pub),("updates",usable)):
            c[key] = max(0,bisect_left(clock,c["end"])-bisect_right(clock,c["start"]))
        c["no_new"] = c["updates"]==0
        c["complete"] = max(0, bisect_left(usable, c["end"]) -
                            bisect_left(valid_starts, c["start"]))
    for a, b, i in spans:
        calls[i]["body_ns"] += b-a
    out = dict(shared=0, ambiguous=0, duplicates=0, unassigned_box_ns=0,
               edge_box_ns=0, missing_box_ns=0, ages=ages, oldest=oldest)
    out["bad_sequences"] = [s[3] for s, ok in zip(sweeps,health) if not ok]
    out["lost_sequences"] = [s[3] for i,s in enumerate(sweeps)
                             if s[3] != (sweeps[i-1][3]+1 if i else 0)]
    out["bins"] = sum(eligible)
    for key in ("raw", "gap", "edge", "interpolated"):
        out[key] = [0., 0.]
    for box in range(8):
        samples = [s[2][box] for s in sweeps]
        mid = [(b[0]+b[1])/2 for b in samples]
        cursor = 0
        observed = 0
        for j in range(1, len(samples)):
            if not eligible[j]:
                continue
            a, b = mid[j-1:j+1]
            x, y = samples[j-1:j+1]
            if b <= a or y[2] < x[2] or y[3] < x[3]:
                raise ValueError("reversed bin")
            delta = [y[2]-x[2], y[3]-x[3]]
            out["duplicates"] += delta == [0, 0]
            width = b-a
            inside = max(0, min(b, end)-max(a, start))
            observed += inside
            edge = width-inside
            while cursor < len(spans) and spans[cursor][1] <= a:
                cursor += 1
            k, weights = cursor, {}
            while k < len(spans) and spans[k][0] < b:
                l, r, i = spans[k]
                w = min(r, b)-max(l, a)
                weights[i] = weights.get(i, 0)+w
                if l <= a <= r or l <= b <= r:
                    calls[i]["uncovered"] = False
                k += 1
            gap = inside-sum(weights.values())
            if gap < 0:
                raise ValueError("work outside query")
            out["shared"] += len(weights) > 1
            out["unassigned_box_ns"] += gap
            out["edge_box_ns"] += edge
            for d in range(2):
                out["raw"][d] += delta[d]
                out["gap"][d] += delta[d]*gap/width
                out["edge"][d] += delta[d]*edge/width
            for i, w in weights.items():
                c = calls[i]
                c["covered_box_ns"] += w
                c["unresolved"] |= w != width
                out["ambiguous"] += w != width
                for d in range(2):
                    share = delta[d]*w/width
                    c["assigned"][d] += share
                    if w != width:
                        out["interpolated"][d] += share
        out["missing_box_ns"] += end-start-observed
    for c in calls:
        c["indeterminate"] = c["start"] == c["end"]
        c["partial"] = c["indeterminate"] or c["covered_box_ns"] < 8*c["body_ns"]
        c["unresolved"] |= c["partial"]
    out["assigned"] = [sum(c["assigned"][d] for c in calls) for d in range(2)]
    out["conserved"] = all(isclose(out["raw"][d], out["assigned"][d] +
        out["gap"][d] + out["edge"][d], rel_tol=1e-10, abs_tol=1e-8) for d in range(2))
    return out
