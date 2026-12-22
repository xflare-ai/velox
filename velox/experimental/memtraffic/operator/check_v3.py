"""Re-seal mutated task inputs locally, independent of the inventory checks."""
from replay import *

root=Path(sys.argv[1])
pin,results,_=manifest(root,1568)
with open(root/'out/records.bin','rb') as f:
    good=f.read(v.BASE+704*292)
size=len(good)
def case(name,want,*changes,seen=None):
    x=bytearray(good)
    for offset,value in changes:
        x[offset:offset+8]=Q(value)
    try:
        actual=record(bytes(x),0,seen or set(),pin,results)['status']
    except ValueError as exc:
        actual=str(exc)
    if actual!=want:raise ValueError((name,actual,want))
    print(name,actual)

def val(k):return words(good,k,1)[0]
case('clean',v.OK)
for offset in [8,16,24,32,40,48,56,64,72,80,88,136,168,200,232,264,296,328,360,368,
               376,384,416,584,592,600,608,616,624,632,640,648,656,904,6024,6088,6104,19464]:
    case('binding'+str(offset),I,(offset,val(offset)^1))
case('reused',I,seen={val(904)})
case('short',I,(984+24,16))
case('eof',U,(984+24,0))
case('missingDirect',U,(984+840*5,0))
case('missingAudit',U,(1824+128,1))
case('shortClock',U,(2664+16,val(2664+8)))
case('auditClock',U,(1824+136+16,val(1824+136+8)))
case('serviceClock',U,(v.BASE+16,val(v.BASE+8)))
case('clockBeforeHistogram',U,(v.BASE+24,0),(19464,0))
case('torn',I,(v.BASE+32,val(v.BASE+32)^1))
case('rawBack',I,(v.BASE+352+32+64,0))
case('claimedExhaustedCommit',I,(v.BASE+32+24,0xff08))
case('negativeOffset',I,(v.BASE+32+40,-1))
case('lostCap',U,(v.BASE+32+32,0))
case('finalAhead',U,(5184+48,1))
case('finalShortfall',v.M,(5184+48,val(5184+48)+1))
case('badTable',I,(6024+72,0))
for j in [0,1,2,3,4,5,6,7,14,15]:
    off=65536+j*8
    case('row'+str(j),I,(off,val(off)^1))

case('shortMissingFinal',U,(1008,16),(5184,0))
case('shortCollapsedDirect',U,(1008,16),(2680,val(2672)))
case('zeroIDReverseService',U,(904,0),(v.BASE+24,val(v.BASE)-1))
case('shortMissingService',U,(1008,16),(v.BASE+24,MAX))
case('missingSerialized',U,(480,MAX))
case('missingCPUStart',U,(488,0))
case('missingCPUPre',U,(504,MAX))
case('shortBadRowClock',U,(1008,16),(65536+64,MAX))

# Use private, short prefixes from the archived input. Recompute the complete
# end frame after every edit, including the test that replaces the masters pin.
from tempfile import TemporaryDirectory
import shutil

def sidecars(tmp):
    test=tmp/'full'
    test.mkdir()
    dest=test/'out'
    dest.mkdir()
    (tmp/'build').symlink_to((root.parent/'build').resolve())
    for f in root.glob('*'):
        if f.is_file(): shutil.copyfile(f,test/f.name)
    shutil.copyfile(root/'out/results.bin',dest/'results.bin')
    n=16
    names=('source','sink','completion','samples','quiet')
    orig={}
    for name,k,size in zip(names,(n,n,n,2*n,n//4),(56,64,308,107,48)):
        f=root/'out'/(name+'.bin')
        orig[name]=struct.pack('<I',k)+f.read_bytes()[4:4+k*size]
    length=sum(words(orig['source'],20+56*i,1)[0] for i in range(n))
    with (root/'out/records.bin').open('rb') as f:
        (dest/'records.bin').write_bytes(f.read(length))
    original=(root/'run.bin').read_bytes()
    def exercise(label,edits=(),run=None,want=U):
        parts={k:bytearray(x) for k,x in orig.items()}
        for k,i,x in edits:
            parts[k][4+i:12+i]=Q(x)
        for k in names:(dest/(k+'.bin')).write_bytes(parts[k])
        frame=original if run is None else run
        (test/'run.bin').write_bytes(frame)
        (test/'end.bin').write_bytes(H(frame)+b''.join(H(parts[k]) for k in names)+Q(n)+V(range(n,1568))+Q(0,1))
        try:
            if run is not None:
                manifest(test,n)
                verdict=v.OK
            else:
                verdict=verify(test,n,{})
        except ValueError as exc:
            verdict=str(exc)
        if verdict!=want:raise ValueError((label,want,verdict))
        print(label,verdict)
    exercise('prefix16',want=v.OK)
    for label,offset in [('threadEnd',48),('processEnd',56),('wallEnd',64)]:
        for bad in (0,MAX):exercise(label+str(bad),[('completion',offset,bad)])
    for name,offset in [('thread',48),('process',56)]:
        exercise(name+'Continuity',[('completion',offset,MAX-1)])
    for phase in (0,1):
        for bad in (0,MAX):exercise('sample'+str(phase)+'-'+str(bad),[('samples',107*phase+16,bad)])
    t0_end=words(orig['completion'],4+64,1)[0]
    exercise('afterBeforeWall',[('samples',123,t0_end-1)])
    exercise('preBeforePriorPost',[('samples',230,t0_end-1)])
    exercise('sampleDuringQuiet',[('samples',16,words(orig['quiet'],44,1)[0]-1)])
    overlap=[('quiet',96+j,words(orig['quiet'],4+48+j,1)[0]) for j in (32,40)]
    exercise('duplicateQuiet',overlap)
    exercise('threeFaults',overlap+[('samples',123,MAX),('completion',48,MAX)])
    exercise('missingQuietEnd',[('quiet',40,MAX)])
    exercise('missingReceipt',[('sink',56,MAX),('completion',32,MAX)])
    exercise('wrongClock',run=original.replace(b'CLOCK_MONOTONIC_RAW',b'CLOCK_MONOTONIC_BAD'))
    exercise('changedSource',run=original[:12]+b'X'+original[13:])
    exercise('panel1',run=original[:-16]+Q(1)+original[-8:])
    exercise('expired',run=original[:-8]+Q(1))
    exercise('trailingBytes',run=original+b'x')
    exercise('badLength',run=original[:8]+bytes.fromhex('ffffffff')+original[12:])
    for name,start in [('masters',372),('topology',404)]:
        path=test/(name+'.bin')
        old=path.read_bytes()
        path.write_bytes(old+b'x')
        exercise(name+'Replacement',run=original[:start]+H(old+b'x')+original[start+32:])
        path.write_bytes(old)
    exercise('mode',run=original.replace(b'synthetic-unbooked',b'synthetic-approved'))
    exercise('wrongHost',run=original.replace(b'work',b'host'))

with TemporaryDirectory(dir=os.environ.get('C68B_SCRATCH','.')) as tmp:
    sidecars(Path(tmp))
