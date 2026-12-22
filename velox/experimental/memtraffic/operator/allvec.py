"""Offline ALL extraction. Fake counters, arithmetic only."""
from fractions import Fraction
import json
import os
from pathlib import Path
import sys

import replay
from provenance import digest, require
from seal import draw, mapping, v

NOTICE = 'fake counters, arithmetic only'


def checked_replay(*args):
    # A missing census element reaches sum/min before within can reject it.
    try:
        status = replay.verify(*args)
    except TypeError as exc:
        raise ValueError('UNRESOLVED census or malformed record') from exc
    require(status == v.OK, 'not INTACT')


def validate(key, entries, mask, within):
    b, label, r = key
    require(label in ('B','D') and b in range(48) and r in range(8), 'task')
    require(len(mask) == len(set(mask)) == 4 and
            all(type(i) is int and 0 <= i < 221 for i in mask) and
            mask == v.plan(b,r,False)[2], 'SEL draw')
    vectors = [[None]*221 for _ in range(5)]
    seen = set()
    for i, values in entries:
        require(type(i) is int and 0 <= i < 221 and i not in seen, 'ordinal')
        seen.add(i)
        require(len(values) == 5 and all(type(x) is int and x >= 0 for x in values),
                'delta')
        for vector, value in zip(vectors, values):
            vector[i] = value
    require(seen == set(range(221)) and len(within) == 5, 'coverage')
    for values, frozen in zip(vectors, within):
        require(len(values) == 221 and None not in values, 'incomplete')
        total = sum(values)
        estimate = Fraction(221*sum(values[i] for i in mask),4)
        peak = values.index(max(values))
        variance = Fraction(217*(221*sum(x*x for x in values)-total**2),880)
        require([estimate,total,variance,peak,int(peak in mask)] ==
                [*frozen[:3],*frozen[5:]], 'within mismatch')
    return dict(key=key, mask=mask, vectors=vectors)


def reconstruct(x, group):
    require(len(x) == v.BASE+446*704, "census record length")
    history = v.History(list(replay.words(x,904,4)),group,set())
    stats = [[0]*31 for _ in range(4)]
    for j in range(3):
        replay.read_direct(x,j,history,stats)
    pos = v.BASE
    for row,(k,i) in zip(v.ROW.iter_unpack(memoryview(x)[65536:v.BASE]),mapping,strict=True):
        if row[7] == v.MASK:
            continue
        require(row[7] == pos, 'snapshot offset')
        history.end = row[8]
        pre = history.snap(replay.snap(x,pos,stats[0]))
        history.end = row[12]
        post = history.snap(replay.snap(x,pos+352,stats[1]))
        pos += 704
        if v.strata[k][0] == (0,0,3,1):
            yield i, [*(b-a for a,b in zip(pre,post)), row[12]-row[9]]
    require(pos == len(x), 'record length')


def extract(root, target, build=None):
    import verify_sf1
    pin = verify_sf1.attest(root,build) if build else None
    rows = {}
    source = (root/'out/source.bin').read_bytes()
    checked_replay(root,1568,rows,pin)
    require(len(rows) == 1568 and source == (root/'out/source.bin').read_bytes(), 'panel')
    export = v.export(rows,v.OK)
    require((Path(os.environ['C68B_SEAL'])/'draws.bin').read_bytes() ==
            b''.join(draw(b,r) for b in range(-1,48) for r in range(8)), 'draws')
    tasks = []
    with (root/'out/records.bin').open('rb') as stream:
        for t,key in enumerate(v.tasks):
            offset = 4+56*t
            length, = replay.words(source,offset+16,1)
            x = stream.read(length)
            require(len(x)==length and digest(x)==source[offset+24:offset+56], 'record')
            b,label,r = key
            if label in ('B','D') and b >= 0:
                row = rows[key]
                tasks.append(validate(key,reconstruct(x,int(label=='D')),row['mask'],row['within']))
        require(not stream.read(1) and len(tasks)==768, 'panel length')
    target.mkdir()
    (target/'export.json').write_bytes(export)
    data = json.dumps(dict(notice=NOTICE, export=digest(export).hex(), tasks=tasks)).encode()
    (target/'allvec.json').write_bytes(data)
    (target/'allvec.sha256').write_text(digest(data).hex()+'  allvec.json\n')
    print(NOTICE, v.OK, len(tasks), digest(export).hex(), digest(data).hex())


if __name__ == '__main__':
    extract(*map(Path,sys.argv[1:]))
