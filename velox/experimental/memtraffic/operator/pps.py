"""Conditional design comparison only. No SCORING inputs or random draws."""
from bisect import bisect_right
from collections import Counter, defaultdict
from fractions import Fraction as F
from itertools import accumulate
import json
from math import lcm, sqrt
from pathlib import Path
import sys

from allvec import NOTICE, v
from c60_sizes import sizes
from provenance import digest, require


def uniform(y, m):
    n = len(y)
    require(0 < m <= n, 'sample size')
    if m == n:
        return F(0)
    return F((n-m)*(n*sum(x*x for x in y)-sum(y)**2), m*(n-1))


class Systematic:
    def __init__(self, weights, m):
        require(0 < m <= len(weights) and all(type(w) is int and w >= 0 for w in weights),
                'size measure')
        cumulative = list(accumulate(weights))
        W = self.W = cumulative[-1]
        self.zero = [i for i,w in enumerate(weights) if not w]
        self.certainty = [i for i,w in enumerate(weights) if m*w >= W]
        require(W and max(weights)*m <= W,
                f'undefined PPS: zero total or oversized certainty {self.certainty}')
        cuts = sorted({m*c % W for c in cumulative}) + [W]
        self.intervals = len(cuts)-1
        mass = self.mass = Counter()
        for u,end in zip(cuts,cuts[1:]):
            sample = tuple(bisect_right(cumulative,(u+j*W)//m) for j in range(m))
            require(len(set(sample)) == m, 'replacement')
            mass[sample] += end-u
        self.pi = [F(sum(p for s,p in mass.items() if i in s),W)
                   for i in range(len(weights))]
        require(sum(mass.values()) == W and self.pi == [F(m*w,W) for w in weights],
                'inclusion probability')
        # Integer units avoid reducing large rational numbers at every start.
        self.scale = lcm(*(p.numerator for p in self.pi if p))
        self.factor = [self.scale*p.denominator//p.numerator if p else 0 for p in self.pi]

    def variance(self,y):
        require(len(y)==len(self.pi), 'population')
        if self.zero:
            return None
        scaled = [x*f for x,f in zip(y,self.factor)]
        target = sum(y)*self.scale
        first = second = 0
        for s,p in self.mass.items():
            error = sum(scaled[i] for i in s)-target
            first += p*error
            second += p*error**2
        require(first == 0, 'HT expectation')
        return F(second, self.W*self.scale**2)


def relative(variance,total):
    return sqrt(variance/total**2) if total and variance is not None else None


def compare(root, size_path):
    design = Systematic(sizes(size_path.read_bytes()),4)
    require(design.intervals == 221, 'intervals')
    data = (root/'allvec.json').read_bytes()
    require((root/'allvec.sha256').read_text() == digest(data).hex()+'  allvec.json\n','hash')
    panel = json.loads(data)
    tasks = panel['tasks']
    require(len(tasks)==768 and {tuple(t['key']) for t in tasks} ==
            {k for k in v.tasks if k[0]>=0 and k[1] in ('B','D')}, 'tasks')
    groups = defaultdict(list)
    detail = []
    zeros = Counter(dict(total=0,all_zero=0,uniform=0,pps=0))
    for task in tasks:
        b,label,r = task['key']
        require(len(task['vectors'])==5, 'events')
        for j,y in enumerate(task['vectors']):
            total = sum(y)
            u,p = uniform(y,4), design.variance(y)
            require(u == v.within(y,task['mask'])[2], 'uniform identity')
            zeros.update(total=int(total==0),all_zero=int(not any(y)),
                         uniform=int(u==0),pps=int(p==0))
            detail.append([b,label,r,j,total,u,p])
            for block in (b,'pooled'):
                for repeats in ('all','0' if r==0 else '1-7'):
                    groups[block,label,j,repeats].append((total,u,p))
    summary = []
    for (b,label,j,repeats),rows in groups.items():
        total = sum(t for t,_,_ in rows)
        u = sum(x for _,x,_ in rows)
        p = None if design.zero else sum(x for _,_,x in rows)
        summary.append(dict(block=b,label=label,event=j,repeats=repeats,n=len(rows),
                            T=total,uniform=u,pps=p,uniform_rse=relative(u,total),
                            pps_rse=relative(p,total)))
    report = dict(notice=NOTICE, export=panel['export'], intervals=design.intervals,
                  samples=[[s,F(p,design.W)] for s,p in design.mass.items()],
                  inclusion=design.pi,zero_sizes=design.zero,certainty=design.certainty,
                  zeros=zeros,undefined=None,columns='block label repeat event T uniform pps',
                  detail=detail,summary=summary)
    (root/'comparison.json').write_text(json.dumps(report,default=str))
    print(NOTICE, len(design.mass), design.zero, design.certainty, zeros)
    for row in summary:
        if row['block']=='pooled':
            print(*(row[k] for k in ('label','event','repeats','T','uniform_rse','pps_rse')))


if __name__ == '__main__':
    compare(*map(Path,sys.argv[1:]))
