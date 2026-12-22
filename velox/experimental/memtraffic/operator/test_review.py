"""Review reproductions. Every mutation has a private copy and fresh framing."""
import os
from pathlib import Path
from shutil import copytree
import sys
from tempfile import TemporaryDirectory

import replay
from provenance import digest, require
from seal import Q, V, v
from transport import receipt, vector
from verify_sf1 import transfer_evidence

gold = Path(os.environ['C68B_STOPS'])
root = Path(sys.argv[1])
scratch = Path(os.environ['C68B_SCRATCH'])
U = v.MASK


def check(name, x, want, task=8):
    try:
        actual = replay.stopped(x, range(task+1,1568))
    except ValueError as exc:
        actual = str(exc)
    require(actual == want, (name,actual,want))
    print(name,actual)


def put(x,off,*values):
    x[off:off+8*len(values)] = Q(*values)


def example(name):
    return bytearray((gold/(name+'.bin')).read_bytes())


x = example('entry-clock')
x[912:920] = x[904:912]
check('duplicate-ID-late-clock',x,v.U)
x = example('wrong-token')
put(x,65672,U)
check('invalid-inner-begin',x,v.U)
x = example('failed-exit')
put(x,65664+352+8,U)
check('unpublished-inner-begin',x,v.U)
x = example('wrong-token')
put(x,65664+32+24,0)
check('missing-attempt',x,v.U)
x = example('pre-audit')
pre = example('success')[1960:2312]
x[1824:2664] = Q(1,13,14,16,0,4,10)+bytes(72)+Q(1)+pre+bytes(352)
put(x,19960,1,1,0,0,3,1)
put(x,20504,U,U,16)
check('short-positive',x,v.I)
for name,pos,value in [('missing-pre',1960,bytes(352)),('missing-end',1840,Q(U)),
                       ('pre-after-read',1984,Q(15)),('missing-slot',2016,Q(0))]:
    y = x.copy()
    y[pos:pos+len(value)] = value
    check(name,y,v.U)

x = example('post-audit')
# B post service inherits the exhausted slot evidence from the post audit.
b = 984+3*840
put(x,b,1)
x[b+520:b+840] = x[b+840+520:b+840+840]
x[b+840:b+1680] = Q(0,U,U)+bytes(816)
put(x,19960,3,3,0,0,3,3)
put(x,20208,3,2,7,0,3,3)
put(x,20456,13,0,4)
put(x,20520,16)
check('B-full-exhausted-post',x,v.U)
put(x,b+40,5)
check('B-proven-malformed-nr',x,v.I)
put(x,b+488+8,U)
check('B-clock-before-nr',x,v.U)

refusal = (root/'first-open/out/records.bin').read_bytes()
for k in range(84):
    for offset in (6024,6088):
        x = bytearray(refusal)
        x[offset+k*160] ^= 1
        check(f'refusal-key-{k}-{offset}',x,v.I,0)


def reseal(path, n):
    out = path/'out'
    hashes = b''.join(digest((out/(k+'.bin')).read_bytes())
                      for k in ('source','sink','completion','samples','quiet'))
    pin = digest((path/'run.bin').read_bytes())
    (path/'end.bin').write_bytes(pin+hashes+Q(n)+V(range(n,1568))+Q(0,1))
    return pin


def rejected(label, fn):
    try:
        fn()
    except ValueError as exc:
        print(label,'rejected',exc)
    else:
        raise RuntimeError(label)


with TemporaryDirectory(dir=scratch) as temp:
    path = Path(temp)/'drop'
    copytree(root/'drop',path)
    for name,off,val in [('samples',4,999),('quiet',4,444),('sink',60,0),
                         ('samples',20,0),('quiet',44,U),('completion',80,18),
                         ('samples',28,123),('quiet',28,1)]:
        f = path/'out'/(name+'.bin')
        raw = f.read_bytes()
        x = bytearray(raw)
        put(x,off,val)
        f.write_bytes(x)
        pin = reseal(path,1)
        rejected(f'drop-{name}-{off}',lambda:transfer_evidence(path,pin,'drop'))
        f.write_bytes(raw)
    body = bytearray((path/'out/records.bin').read_bytes())
    body[65536] ^= 1
    for name in ('records.bin','sink.raw'):
        (path/'out'/name).write_bytes(body)
    entry = receipt(0,body)
    (path/'out/source.bin').write_bytes(vector([entry]))
    (path/'out/sink.bin').write_bytes(vector([entry+Q(U)]))
    pin = reseal(path,1)
    rejected('resealed-body',lambda:transfer_evidence(path,pin,'drop'))

    for name,n in [('first-open',1),('partial-open',1),('eighth',8)]:
        path = Path(temp)/name
        copytree(root/name,path)
        for filename in ('records.bin','completion.bin','quiet.bin'):
            f = path/'out'/filename
            old = f.read_bytes()
            f.write_bytes(old+b'x')
            pin = reseal(path,n)
            rejected(name+'-surplus-'+filename,lambda:replay.verify(path,n,{},pin))
            f.write_bytes(old)
        f = path/'out/completion.bin'
        x = bytearray(f.read_bytes())
        put(x,len(x)-8,0)
        f.write_bytes(x)
        pin = reseal(path,n)
        rejected(name+'-false-exit',lambda:replay.verify(path,n,{},pin))
