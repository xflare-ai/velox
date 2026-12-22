"""Generate per-path strict field mutations and a coverage ledger."""
from pathlib import Path
import sys

from fixture_qa import (SCRIPT, H, Q, U, end_frame, envelope, r, receipt, require,
                        task, v, vector)


def read_case(name):
    if name in SCRIPT:
        gold = Path('test')
        x = (gold/(name+'.bin')).read_bytes()
        pin = H(b'fixture-run')
        # ENCODING 94 supplies standalone framing excerpts, not a panel.
        # Scope them to the task, retaining only observed pre-quiet.
        entry = receipt(8,x)
        done = (gold/'completion.bin').read_bytes()[:-8]+Q(1)
        frames = dict(source=vector([entry]),sink=vector([entry+done[36:44]]),
                      completion=done,samples=(gold/'samples.bin').read_bytes(),
                      quiet=vector([(gold/'quiet.bin').read_bytes()[4:52]]))
        frames.update(body=x,copy=x,end=end_frame(pin,frames,9))
        return frames,pin,None,101
    root = Path('step2/full') if name=='success' else Path('cases')/name
    out = root/'out'
    pin = H((root/'run.bin').read_bytes())
    _,results,_ = r.manifest(root,1568 if name=='success' else 1,pin)
    frames = {k:(out/(k+'.bin')).read_bytes()
              for k in ('source','sink','completion','samples','quiet')}
    size, = r.words(frames['source'],20,1)
    for k,file in [('body','records.bin'),('copy','sink.raw')]:
        with (out/file).open('rb') as stream:
            frames[k] = stream.read(size)
    frames['end'] = (root/'end.bin').read_bytes()
    owner = int((root/'pids').read_text().split()[1])
    return frames,pin,results,owner


def reseal(base, name, pin, frame, value):
    data = base.copy()
    data[frame] = value
    t = 8 if name in SCRIPT else 0
    if frame == 'body':
        data['copy'] = bytes(memoryview(value)[:len(base['copy'])])
        for key,blob in [('source',value),('sink',data['copy'])]:
            data[key] = data[key][:4]+receipt(t,blob)+data[key][60:]
    if frame != 'end':
        data['end'] = end_frame(pin,data,1568 if name=='success' else t+1)
    return data


def put(x, pos, *args):
    x[pos:pos+8*len(args)] = Q(*args)


def targeted(name, base, pin, results, owner):
    def probe(label,x,accepted=False,semantic=None):
        data = reseal(base,name,pin,'body',x)
        envelope(data,name,pin,owner)
        try:
            if semantic:
                semantic(x)
            else:
                task(x,name,pin,results)
        except ValueError as exc:
            require(not accepted,(label,exc))
            print('specific',name,label,'rejected',exc)
        else:
            require(accepted,(name,label,'escaped'))
            print('control',name,label,'accepted')
    x = bytearray(base['body'])
    if name.endswith('overflow'):
        start, = r.words(x,65608,1)
        def zero_elapsed(y):
            put(y,65608,*([start]*4))
        y = x.copy()
        if name=='counter-overflow':
            put(y,66112,0,0)
            probe('zero-slot0',y)
        else:
            zero_elapsed(y)
            probe('zero-elapsed',y)
        zero_elapsed(y)
        for i in range(4):
            put(y,66112+80*i,0,0)
        probe('both-zero',y)
        y = x.copy()
        put(y,66352,0,0)
        probe('wrap-zero-cycles',y,True)
        require(r.stopped(y,range(1,1568),run=pin)==v.I,'zero cycles priority')
        y = x.copy()
        put(y,6176,7536)
        # The committed prefix cannot contain this version. Exercise the
        # producer's reason choice separately from that contradiction.
        from verify_sf1 import overflow_cause
        overflow_cause(y,name)
        probe('wrap-version-limit',y)
        try:
            verdict = r.stopped(y,range(1,1568),run=pin)
        except ValueError as exc:
            verdict = str(exc)
        require(verdict == v.I,'impossible prefix must fail integrity')
    elif name in ('pre-audit','post-audit'):
        p = 1960 if name=='pre-audit' else 4832
        t, = r.words(x,p,1)
        value = 0 if name=='pre-audit' else 446
        x[p+112:p+192] = x[p+32:p+112]
        put(x,p+32,2*t*(1+2**32),1,48,1,1,0,t,t,value,value)
        put(x,20504,1)
        def strict(y):
            require(r.validate_stop(y,range(9,1568),strict=True)==v.U,'exhaustion')
        probe('one-accepted-before-exhaustion',x,True,strict)
        if value:
            put(x,4344+64,447)
        else:
            put(x,p+104,1)
        probe('regressed-post' if value else 'bad-pre-reconstruction',x,False,strict)
    elif name=='exhaustion':
        put(x,65704,1)
        probe('stale-index',x)


def schema(name,x,frames):
    # A field is a named wire member, instantiated at a representative
    # occurrence per path. Cover failed/accepted and absent roles separately.
    def fields(section, pos, names, check, frame='body', width=8):
        for i,key in enumerate(names.split()):
            yield (section+'.'+key,frame,pos+i*width,width,check)
    def packet(section,p):
        yield from fields(section,p,'start begin end finish','service bounds / request bins')
        for i in range(4):
            yield from slot_fields(section+"["+str(i)+"]",p+32+80*i)
    def slot_fields(section,k):
        yield from fields(section+'.slot',k,'seqBefore seqAfter','sequence pair',width=4)
        yield from fields(section+'.slot',k+8,'index width attemptInfo capability offset enabled running raw value',
                          'snap / History.snap / failed_service / zero template')
        yield from fields(section+'.slot.retry',k+24,'count odd changed endOdd reserved',
                          'attempt bitmap or zero template',width=1)
    yield from fields('header',0,'magic version headerUsed task generation block repeat warm label position mode group rowCount snapCount committedRows committedPairs status','record / validate_stop framing and schedule')
    yield from fields('header',136,'run scoring design draw selection population orderedCalls','pins, expected plan, observed trace',width=32)
    yield from fields('header',360,'callFNV depth resultCount','trace and publication')
    yield from fields('header',384,'orderedResult multisetResult','reference or absent hashes',width=32)
    yield from fields('header',448,'origin construct deletion release serialized threadStart processStart threadPre processPre voluntary involuntary minor major owner before after migrations','envelope / task resources / evidence / scripted profile')
    for i in range(4):
        yield from fields('attr'+str(i),584+80*i,'type config config1 config2 readFormat pid cpu flags gpMask ocrMSR','sealed attrs')
        yield from fields('header',904+8*i,'ioctlID'+str(i),'IDs / direct correspondence')
    yield from fields('header',936,'opened mapped enabled disabled unmapped closed','teardown / lifecycle')
    yield from fields('header',20528,'padding','zero fill',width=1)
    yield from fields('failure',20456,'stage errno direct row snap token slot attempt reason','strict_acquisition / scripted / evidence')
    yield from fields('stratum',6024,'pipeline op method class suffix node driver N q weightNumerator weightDenominator calls active selected selectedActive delta0 delta1 delta2 delta3 version','sealed stratum and replayed committed totals')
    for i,key in enumerate(('entry','exit','auditPre','auditPost')):
        yield from fields(key,19464+i*248,'requests commits retries misses maximum '+' '.join('bin'+str(j) for j in range(26)),'replayed statistics incl. failed service')
    n,ns = r.words(x,96,2)
    if n:
        yield from fields('row',65536,'sequence pipeline op method ordinal stratum flags offset enter start entered leave stop left generation token','row identity, lifecycle and publication')
        for i in range(8):
            yield ('row.flag'+str(i),'body',65584,1,'row commit and service flags')
    for i in range(min(ns,2)):
        yield from packet('callback'+str(i),65536+128*n+352*i)
    nd, = r.words(x,20472,1)
    roles = [0] if not nd else [0,1]
    if name=='post-audit':
        roles.append(4)
    if nd==6:
        roles.append(5)
    if nd and nd<6:
        roles.append(nd)
    for j in roles:
        p = 984+840*j
        key = 'direct'+str(j)
        yield from fields(key,p,'state begin end length errno nr enabled running value0 id0 value1 id1 value2 id2 value3 id3 bracketCount','read_direct / partial direct / unused template')
        yield from packet(key+'.pre',p+136)
        yield from packet(key+'.post',p+488)
    for frame in ('source','sink','completion','samples','quiet'):
        yield from fields(frame,0,'count','vector count and EOF',frame,4)
    for key in ('source','sink'):
        yield from fields(key,4,'task generation bytes','receipt',key)
        yield from fields(key,28,'digest','copy digest',key,32)
    yield from fields('sink',60,'receivedRaw','receipt time','sink')
    yield from fields('completion',4,'task generation stage errno received released threadEnd processEnd wallEnd','envelope order / stage','completion')
    yield from fields('completion',76,'teardownCount','teardown vector','completion',4)
    yield from fields('completion',80,'stageT descriptor errnoT','reverse teardown','completion')
    yield from fields('completion',len(frames['completion'])-40 if name!='success' else 272,'stdout','empty stdout','completion',32)
    yield from fields('completion',len(frames['completion'])-8 if name!='success' else 304,'exit','terminal status','completion')
    yield from fields('sample',4,'task phase sampleRaw tid cpu node package siblingCPU siblingOnline','owner, topology and chronology','samples')
    yield from fields('sample',76,'affinityCount','affinity vector','samples',4)
    yield from fields('sample',80,'cpuAffinity','affinity vector','samples')
    yield from fields('sample',88,'clockLength','clock framing','samples',4)
    yield from fields('sample',92,'clock','clock name','samples',19)
    yield from fields('sampleAfter',111,'task phase sampleRaw tid cpu node package siblingCPU siblingOnline','owner, topology and chronology','samples')
    yield from fields('sampleAfter',183,'affinityCount','affinity vector','samples',4)
    yield from fields('sampleAfter',187,'cpuAffinity','affinity vector','samples')
    yield from fields('sampleAfter',195,'clockLength','clock framing','samples',4)
    yield from fields('sampleAfter',199,'clock','clock name','samples',19)
    yield from fields('quiet',4,'block position label side beginRaw endRaw','cell identity and quiet duration','quiet')
    yield from fields('end',0,'run source sink completion samples quiet','end_frame hashes','end',32)
    yield from fields('end',192,'attempted','attempted prefix','end')
    yield from fields('end',200,'unusedCount','suffix count','end',4)
    if name!='success':
        yield from fields('end',204,'unusedTask','contiguous suffix','end')
    yield from fields('end',len(frames['end'])-16,'expired cleanup','terminal flags','end')


def exercise(name):
    base,pin,results,owner = read_case(name)
    task(base['body'],name,pin,results)
    envelope(base,name,pin,owner)
    targeted(name,base,pin,results,owner)
    missed = []
    count = 0
    for key,frame,pos,size,check in schema(name,base['body'],base):
        buf = bytearray(base[frame])
        require(0<=pos<=len(buf)-size,key)
        old = buf[pos:pos+size]
        buf[pos:pos+size] = bytes(size) if old==bytes([255])*size else bytes([255])*size
        if key.startswith('row.flag') and key != 'row.flags':
            buf[pos] = old[0] ^ (1 << int(key[-1]))
        if key=='quiet.endRaw':
            put(buf,pos,0)
        data = reseal(base,name,pin,frame,bytes(buf))
        try:
            envelope(data,name,pin,owner)
            if frame=='body':
                task(data['body'],name,pin,results)
        except ValueError as exc:
            print('|',name,'|',key,'|',frame,pos,'|',check,'|',exc,'|')
            count += 1
        else:
            print('ESCAPE',name,key,pos,flush=True)
            missed.append(key)
    print('total',name,count,'escaped',len(missed),flush=True)
    return missed


if __name__=='__main__':
    names = sys.argv[1:] or ['counter-overflow','active-overflow','callback','partial-open',
                             *SCRIPT,'success','drop','partial']
    failures = {name:exercise(name) for name in names}
    require(not any(failures.values()),failures)
