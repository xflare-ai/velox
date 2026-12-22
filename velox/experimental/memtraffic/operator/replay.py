"""Offline v3 validation for local synthetic panels. No live acceptance."""
from seal import *
from suffix import validate_suffix
from fractions import Fraction as Fr
from bisect import bisect_left
from functools import lru_cache
from time import monotonic
from pathlib import Path
import json,resource

need,U,I,MAX=v.need,v.U,v.I,v.MASK
def words(x,pos,n):
    return struct.unpack_from('<%dQ'%n,x,pos)
def table(x,size,n):
    need(len(x)==4+size*n and x[:4]==struct.pack('<I',n),U)
    return memoryview(x)[4:]
edges=list(range(50,1001,50))+[1250,1500,2000,4000,8000]
def snap(x,pos,stat):
    z=list(v.SNAP.unpack_from(x,pos))
    a,b,c,d=z[:4]
    need(a<=b<c<=d,U)
    stat[0]+=1
    stat[1]+=1
    stat[3]+=d-a>1000
    stat[4]=max(stat[4],d-a)
    stat[5+bisect_left(edges,d-a)]+=1
    for k in (4,14,24,34):
        seq=z[k]&0xffffffff
        need(z[k]>>32==seq and not seq%2)
        info=z[k+3]
        n=info&255
        need(1<=n<=8 and info>>32==0,U)
        odd,changed,last=(info>>i&255 for i in (8,16,24))
        need((odd|changed)==(1<<(n-1))-1 and not odd&changed and not last&~changed)
        stat[2]+=n-1
        z[k],z[k+3]=seq,n-1
    return z
def read_direct(x,i,hist,stats):
    start=984+i*840
    state,a,b,size,errno,*body=words(x,start,17)
    need(state==2 and not errno and size not in (0,MAX),U)
    need(size==88)
    n=body.pop()
    need(MAX not in body)
    need(n==(0 if i in (0,5) else 2),U)
    frames=[snap(x,start+136+j*352,stats[2+j]) for j in range(n)]
    if not n:need(x[start+136:start+840]==bytes(704))
    return hist.direct(i,(a,b,body,frames))
@lru_cache(None)
def attrs(group):
    raw=v.fixed(16*group)['events']
    return b''.join(Q(4,*e,15,0,MAX,12 if i else 31,255 if not group and i==3 else 15,
                      420+i if group and i>=2 else MAX) for i,e in enumerate(raw))
@lru_cache(None)
def expected(b,r,allscan):
    table,chosen,mask=v.plan(b,r,allscan)
    selection=bytes(int(n in chosen[k]) for k,n in mapping)
    base=[Q(p,o,m,c,'UZR'.index(tag),node,driver,n,q,*(weight or [MAX,MAX]))
          for p,o,m,c,tag,node,driver,n,q,weight,_,_ in table]
    return base,selection,mask,H(b''.join(row[:64] for row in base))
def clocks(*times):
    need(all(0 < value < MAX for value in times), U)


def evidence(x, pairs, bits):
    """Validate every required time before interpreting any counters or IDs."""
    need(words(x,96,5)==(7536,2*pairs,7536,pairs,0),U)
    need(words(x,936,6)==(15,15,1,1,15,15),U)
    need(words(x,20456,9)==(0,0,6,7536,2*pairs,MAX,MAX,MAX,0) and not any(x[20528:65536]),U)
    origin,start,deleted,released,serialized,thr,proc,preT,preP=words(x,448,9)
    clocks(origin,start,deleted,released,serialized,thr,proc,preT,preP)
    need(thr<=preT and proc<=preP and origin+serialized<MAX,U)
    def bounds(pos,lo,hi):
        a,b,c,d=words(x,pos,4)
        need(0<a and lo<=a<=b<c<=d<=hi and d<MAX,U)
        return d
    prev=0
    for j in range(6):
        if j==3:
            need(prev<=start<=deleted<=released,U)
            prev=released
        off=984+j*840
        state,a,b,size,err=words(x,off,5)
        frames=words(x,off+128,1)[0]
        need(state==2 and size not in (0,MAX) and err==0,U)
        need(frames==(0 if j in (0,5) else 2),U)
        need(0<a and prev<=a<b<=serialized,U)
        if frames:
            bounds(off+136,prev,a)
            prev=bounds(off+488,b,serialized)
        else:
            prev=b
    prev=start
    pos=v.BASE
    for i,selected in enumerate(bits):
        a,s,u,w,e,d=struct.unpack_from('<6Q',x,65600+128*i)
        need(prev<=a<=s<=u<=w<=e<=d<=deleted,U)
        if selected:
            bounds(pos,a,s)
            bounds(pos+352,e,d)
            pos+=704
        prev=d
    need(pos==len(x),U)


def record(x,t,seen,run,results):
    b,l,r=v.tasks[t]
    arm=ord(l)-65
    group=arm//2
    census=bool(arm%2)
    pairs=446 if census else 292
    need(len(x)<=v.CAP)
    need(len(x)==v.BASE+pairs*704,U)
    base,bits,mask,pop=expected(b,r,census)
    evidence(x,pairs,bits)
    need(x[:8]==b'C68BOP03' and words(x,8,11)==(3,20528,t,t+1,b&MAX,r,int(b<0),arm,v.orders[b+1].index(l),0,group))
    need(x[136:328]==run+bytes.fromhex(v.PIN+'9f37022fe25b72ea37bc6232c9013caf06942163bf6a95322a7ab5539d9f5e40')+
         H(draw(b,r))+H(bits)+pop)
    need(x[328:448]==H(calls)+Q(0x6dee40b4f119a2a5,1,38)+results)
    need(x[584:904]==attrs(group) and MAX not in words(x,520,4))
    origin,start,deleted,released,serialized=words(x,448,5)
    hist=v.History(list(words(x,904,4)),group,seen)
    stats=[[0]*31 for _ in range(4)]
    direct=[]
    for j in range(3):direct.append(read_direct(x,j,hist,stats))
    need(hist.end<=start<=deleted<=released,U)
    hist.end=start
    reductions=[[0]*9 for _ in base]
    vectors=[[None]*221 for _ in range(5)]
    pos=v.BASE
    gaps=[0]*4
    for i,row in enumerate(v.ROW.iter_unpack(memoryview(x)[65536:v.BASE])):
        k,n=mapping[i]
        sel=bits[i]
        need(row[0]==i and row[1:5]==keys[i] and row[5]==k and row[6]==(207 if sel else 66)
             and row[7]==(pos if sel else MAX) and row[14:]==(t+1,((t+1)<<32)|(i+1)))
        a,s,u,w,e,d=row[8:14]
        need(hist.end<=a<=s<=u<=w<=e<=d<=deleted,U)
        active=e-s
        z=reductions[k]
        z[0]+=1; z[1]+=active
        target=v.strata[k][0]==v.TARGET
        if target:
            need(vectors[4][n] is None)
            vectors[4][n]=active
        if sel:
            hist.end=a
            first=snap(x,pos,stats[0])
            pre=hist.snap(first)
            need(hist.end<=s,U)
            hist.end=e
            last=snap(x,pos+352,stats[1])
            post=hist.snap(last)
            need(hist.end<=d,U)
            pos+=704
            z[2]+=1; z[3]+=active; z[8]+=1
            for j in range(4):
                delta=post[j]-pre[j]
                need(delta>=0)
                hist.flag(not group and j==3 and delta==0)
                z[4+j]+=delta
                if target:vectors[j][n]=delta
            for j,value in enumerate((last[1]-first[2]-active,last[2]-first[1]-active,u-a,d-w)):
                gaps[j]+=value
        hist.end=d
    need(pos==len(x))
    hist.end=released
    for j in range(3,6):direct.append(read_direct(x,j,hist,stats))
    need(hist.end<=serialized,U)
    need(x[6024:19464]==b''.join(key+Q(*values) for key,values in zip(base,reductions)))
    need(x[19464:20456]==b''.join(Q(*row) for row in stats))
    J=[y-z for y,z in zip(direct[3],direct[2])]
    sums=[sum(row[4+i] for row in reductions) for i in range(4)]
    need(all(0<=a<=b for a,b in zip(sums,J)))
    hist.flag(not group and not J[3])
    widths=[words(x,992+j*840,2) for j in range(6)]
    lo=widths[3][0]-widths[2][1]
    hi=widths[3][1]-widths[2][0]
    bounds=[lo,Fr(lo+hi,2),hi]
    total=sum(z[1] for z in reductions)
    weight=Fr(1) if census else Fr(221,4)
    selected=range(221) if census else mask
    active=vectors[4]
    return dict(status=hist.verdict(),flags=sorted(hist.flags),J=J,sums=sums,bounds=bounds,
        uncovered=[z-total for z in bounds],widths=[y-x for x,y in widths],gaps=gaps,
        short=min(active)<1000,X=[sum(ev[i] for i in selected)*weight for ev in vectors[:4]],
        F=sum(active),P=sum(active[i] for i in selected)*weight,
        mask=mask,within=[v.within(ev,mask) for ev in vectors] if census else [])

def text(s):
    return struct.pack('<I',len(s))+s.encode()
# This verifier is deliberately limited to the captured synthetic run.
PRODUCER = 'ee3d380cda37b2d0db7b862375fe7073250afa6c'
BINARY = '43f2c136eeb0ea716ea6e0ed081663a1239d0387d40ae77628be03d5743724fb'
DEADLINE = 487565315059002

def run_frame(root,run,ref):
    pos=0
    def take(n):
        nonlocal pos
        need(0<=n<=len(run)-pos,U)
        value=run[pos:pos+n]
        pos+=n
        return value
    def field(expected):
        size,=struct.unpack('<I',take(4))
        need(take(size)==expected.encode(),U)
    need(take(8)==Q(3),U)
    field(PRODUCER)
    need(take(32)==bytes.fromhex(BINARY)==H((root.parent/'build/fake').read_bytes()))
    for filename,digest in [('libraries','1d4f7973982f208453666e2730e18b3a5adc6808e29850323f8dc7c7ff28bb08'),
                            ('inputs','91c48bf4aa63ce5aefca33026bbb87d091f850cb0c71865d8f7f68b5565b5c77')]:
        need(take(32)==bytes.fromhex(digest)==H((root/(filename+'.bin')).read_bytes()))
        if filename=='libraries':
            need(take(64)==bytes.fromhex(json.loads(ref)['sql_sha256']+'b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d'))
    need(take(160)==H(ref)+H(calls)+H(v.policy)+H(orders)+H(b''.join(draw(b,r) for b in range(-1,48) for r in range(8))))
    for filename,expected in [('masters',H(b'order')+H(b'select')+text('synthetic deterministic')),
                              ('topology',Q(2,0,0,3,1))]:
        need((root/(filename+'.bin')).read_bytes()==expected and take(32)==H(expected),U)
    for value in ('2-3','0x133','6.8.0-149-generic','CLOCK_MONOTONIC_RAW','synthetic-unbooked'):
        field(value)
    need(take(32)==bytes(32),U)
    field('work')
    need(take(16)==Q(0,DEADLINE) and pos==len(run),U)


def completions(raw, n):
    """Frame each teardown independently. Reject truncation and surplus bytes."""
    need(raw[:4] == struct.pack('<I',n),U)
    pos = 4
    entries = []
    for t in range(n):
        need(pos+116 <= len(raw),U)
        k, = struct.unpack_from('<I',raw,pos+72)
        end = pos+116+24*k
        need(k <= 8 and end <= len(raw),U)
        item = memoryview(raw)[pos:end]
        need(words(item,0,2)==(t,t+1),U)
        need(t+1 == n or item[-8:] == Q(0),U)
        entries.append(item)
        pos = end
    need(pos == len(raw),U)
    return entries


def teardown(x, item):
    opened,mapped,enabled,disabled,unmapped,closed = words(x,936,6)
    need(opened <= 15 and not mapped & ~opened and opened == closed and
         mapped == unmapped and enabled == disabled,U)
    entries = [Q(stage,i,0) for stage,mask in ((17,mapped),(18,opened))
               for i in range(3,-1,-1) if mask & (1<<i)]
    need(item[72:-40] == struct.pack('<I',len(entries))+b''.join(entries),U)
    need(item[-40:-8] == H(b''),U)


def manifest(root,n,supervised_pin=None):
    run=(root/'run.bin').read_bytes()
    end=(root/'end.bin').read_bytes()
    hashes=[(root/'out'/(k+'.bin')).read_bytes() for k in ('source','sink','completion','samples','quiet')]
    need(end==H(run)+b''.join(map(H,hashes))+Q(n)+V(range(n,1568))+Q(0,1),U)
    need(0<n<=1568,U)
    ref=(root/'reference.json').read_bytes()
    need(H(ref).hex()=='80e76f1180aba4035cc4d8810a0c3d342ecbbc214583da7b617d9bb2c6d998e1')
    if supervised_pin is None:
        run_frame(root,run,ref)
    else:
        need(H(run) == supervised_pin,U)
    rows=[struct.pack('<I',len(row))+b''.join(text('N' if a is None else 'V'+a) for a in row)
          for row in json.loads(ref)['rows']]
    hdr=struct.pack('<I',38)
    result=hdr+b''.join(rows)
    need(result == (root/'expected.bin').read_bytes())
    result_path = root/'out/results.bin'
    if result_path.exists():
        need(result_path.read_bytes() == result)
    source,sink,raw_done,samples,quiet = hashes
    done = completions(raw_done,n)
    terminal = done[-1][-8:] != Q(0)
    # A stopped cell never enters post-quiet, even on its eighth task.
    qcount = 2*((n-1)//8)+1+int(n%8==0 and not terminal)
    return H(run),H(result)+H(hdr+b''.join(sorted(rows))),(
        table(source,56,n),table(sink,64,n),done,
        table(samples,107,2*n),table(quiet,48,qcount))


def stop_evidence(x):
    """SCORING step 1. Do not interpret IDs, counts or semantic fault bits here."""
    need(65536 <= len(x) <= v.CAP, U)
    n, ns, committed, _, _ = words(x,96,5)
    stage, _, nd, rows, snaps, token, slot, attempt, reason = words(x,20456,9)
    need(nd <= 6 and rows == n <= 7536 and snaps == ns <= 892 and
         len(x) == 65536+128*n+352*ns, U)
    opened,mapped,enabled,disabled,unmapped,closed = words(x,936,6)
    need(opened == closed and mapped == unmapped and enabled == disabled and
         not mapped & ~opened and not reason & (4 | 1024 | 2048 | 4096), U)
    origin,start,deleted,released,serialized,ts,ps,tp,pp = words(x,448,9)
    clocks(origin,serialized,ts,ps,tp,pp)
    need(ts <= tp and ps <= pp and origin+serialized < MAX,U)
    required = {2:0,3:0,4:1,5:1,6:2,7:3,8:3,9:3,10:3,11:3,12:3,
                13:4,14:5,15:5,16:6}
    need(nd == required.get(stage,nd),U)

    def packet(pos, lower, upper, skipped=False, failed=False):
        a,b,c,d = words(x,pos,4)
        need(0 < a and lower <= a <= d <= upper and d < MAX,U)
        if skipped:
            need(b == c == MAX and not any(x[pos+32:pos+352]),U)
            return d
        need(a <= b < c <= d,U)
        for i in range(4):
            off = pos+32+80*i
            seq,index,width,info,cap,*_ = words(x,off,10)
            tries = info & 255
            need(1 <= tries <= 8 and info >> 32 == 0,U)
            if failed and i == slot:
                need(tries == attempt and not any(x[off+80:pos+352]),U)
                break
            need(index not in (0,MAX) and width not in (0,MAX) and cap != MAX,U)
        return d

    def direct(j, prev):
        off = 984+840*j
        state,a,b,size,err = words(x,off,5)
        count, = words(x,off+128,1)
        need(state == 2 or (state == 1 and j+1 == nd),U)
        bracket = j not in (0,5)
        if bracket:
            need(count in (1,2),U)
            if state == 2:
                need(count == 2,U)
            prev = packet(off+136,prev,serialized,failed=state==1 and a==MAX)
        else:
            need(count == 0,U)
        need(not any(x[off+136+352*count:off+840]),U)
        # No read, EOF and a failed syscall are all unresolved. A short
        # positive read still needs a complete, accepted pre-snapshot.
        need(0 < a and prev <= a < b <= serialized and size not in (0,MAX) and not err,U)
        if count == 2:
            return packet(off+488,b,serialized,failed=state==1)
        return b

    prev = 0
    for j in range(min(nd,3)):
        prev = direct(j,prev)
    if stage >= 9 and (n or nd >= 3):
        need(prev <= start <= serialized,U)
        prev = start
    pos = 65536+128*n
    for i in range(n):
        flags,_,a,s,u,w,e,d = words(x,65536+128*i+48,8)
        need(0 < a and prev <= a <= serialized,U)
        final = i+1 == n and committed < n
        entry_stop = final and stage == 9 and not flags & 32
        if not entry_stop:
            need(a <= s <= u <= serialized,U)
        if flags & 1:
            need(pos+352 <= len(x),U)
            skipped = entry_stop and not flags & 4 and reason & (2|8)
            prev = packet(pos,a,serialized if entry_stop else s,skipped,not flags & 4)
            pos += 352
        if not final or flags & 64:
            need(u <= w <= e <= serialized,U)
            prev = e
        if flags & 128:
            need(pos+352 <= len(x),U)
            prev = packet(pos,e,serialized if final else d,
                          skipped=final and reason & (2|8) and not flags & 8,
                          failed=not flags & 8)
            pos += 352
        if not final:
            need(prev <= d <= serialized,U)
            prev = d
    need(pos == len(x),U)
    if nd > 3 or (stage >= 13 and n):
        need(prev <= deleted <= released <= serialized,U)
        prev = released
    for j in range(3,nd):
        prev = direct(j,prev)


def stopped(x, unused, seen=None, run=None):
    """Verdict API. Missing evidence dominates all semantic findings."""
    need(len(x) >= 65536, U)
    validate_suffix(unused,words(x,24,1)[0]+1)
    try:
        stop_evidence(x)
    except ValueError as exc:
        if str(exc) == U:
            return U
        raise
    return validate_stop(x, unused, seen, run)


def exit_reason(active, elapsed, sums, deltas, version, group):
    """After an accepted snapshot, wrap takes priority over other exit faults."""
    if active > MAX-elapsed or any(a > MAX-d for a,d in zip(sums,deltas,strict=True)):
        return 512
    if version >= 7536 or (not group and not deltas[3]):
        return 64
    return 0


def validate_stop(x, unused, seen=None, run=None, *, strict=False):
    """Validate a v3 prefix without guessing missing operations or results."""
    need(65536 <= len(x) <= v.CAP, U)
    t, generation = words(x, 24, 2)
    validate_suffix(unused, t + 1)
    b, label, repeat = v.tasks[t]
    arm = ord(label) - 65
    group = arm // 2
    n, ns, committed, pairs, status = words(x, 96, 5)
    stage, error, directs, rows, snaps, token, slot, attempt, reason = words(x, 20456, 9)
    need(status in (1, 2) and 1 <= stage <= 19 and 0 < reason < 8192)
    need((rows, snaps) == (n, ns) and directs <= 6 and n <= 7536 and ns <= 892)
    need(len(x) == 65536 + n * 128 + ns * 352 and not any(x[20528:65536]), U)
    opened, mapped, enabled, disabled, unmapped, closed = words(x, 936, 6)
    if (mapped != unmapped or opened != closed or enabled != disabled
            or reason & (1024 | 2048 | 4096)):
        return U
    need(x[:8] == b'C68BOP03' and words(x, 8, 11) == (
        3, 20528, t, t+1, b & MAX, repeat, int(b < 0), arm,
        v.orders[b+1].index(label), 0, group))
    base, bits, _, pop = expected(b, repeat, arm % 2)
    need(x[168:232] == bytes.fromhex(v.PIN +
        '9f37022fe25b72ea37bc6232c9013caf06942163bf6a95322a7ab5539d9f5e40'))
    need(x[264:328] == H(bits) + pop and x[584:904] == attrs(group))
    if run is not None:
        need(x[136:168] == run and x[232:264] == H(draw(b, repeat)))
    need(n <= committed + 1 and committed <= n)
    if stage < 9:
        need(not (n or committed or pairs or ns))
    if stage < 12:
        need(words(x,464,2) == (MAX,MAX))
    if stage >= 13 and stage <= 16:
        need(n == committed == 7536)
    if slot != MAX or attempt != MAX:
        need(slot < 4 and 1 <= attempt <= 8)
    if not reason & 4:
        origin, construct, deletion, release, serialized, ts, ps, tp, pp = words(x,448,9)
        clocks(origin, serialized, ts, ps, tp, pp)
        need(ts <= tp and ps <= pp and origin+serialized < MAX,U)
        if 9 <= stage <= 11:
            need(0 < construct <= serialized,U)
    trace = calls[:64 * (n + committed)]
    fnv = 14695981039346656037
    for word, in struct.iter_unpack('<Q', trace):
        fnv = (fnv ^ word) * 1099511628211 & MAX
    need(x[328:376] == H(trace) + Q(fnv, int(n != 0)))
    if stage < 13:
        need(not any(x[376:448]))
    for j in range(directs, 6):
        off = 984 + j * 840
        need(x[off:off+840] == Q(0, MAX, MAX) + bytes(816))
    for k,key in enumerate(base):
        offset = 6024+160*k
        need(x[offset:offset+88] == key)
    if strict:
        need(MAX not in words(x,520,4))
    if status == 1:
        need(stage == 2 and not (n or ns or directs or enabled or pairs))
        need(opened == mapped and opened in (0, 1, 3, 7))
        ids = words(x,904,4)
        count = opened.bit_count()
        need(len(set(ids[:count])) == count and all(0 < i < MAX for i in ids[:count]) and not any(ids[count:]))
        if seen is not None:
            need(not seen.intersection(ids[:count]))
            seen.update(ids[:count])
        need(token == slot == attempt == MAX and reason == 1)
        need(not any(x[19464:20456]) and words(x,456,3) == (MAX,MAX,MAX))
        need(all(not any(x[i:i+72]) for i in range(6112,19464,160)))
        return v.refusal(error, True, True)
    if stage <= 3:
        need(not (n or ns or directs or enabled))
        return U
    need((opened, mapped) == (15, 15))
    need(directs == {4:1, 5:1, 6:2, 7:3, 8:3, 9:3, 10:3, 11:3,
                     12:3, 13:4, 14:5, 15:5, 16:6}.get(stage, directs))
    if 9 <= stage <= 11:
        need(enabled == disabled == 1 and error == 0)
        if reason & (512 | 8 | 2):
            need(slot == attempt == MAX)
        if reason & 512:
            need(reason == 512 and stage == 11 and committed + 1 == n)
    before_row = stage == 9 and token == MAX and committed == n
    if 9 <= stage <= 11 and not before_row:
        need(n and token == (generation << 32 | n))
    hist = v.History(list(words(x, 904, 4)), group, seen if seen is not None else set())
    stats = [[0]*31 for _ in range(4)]
    sums = [[0]*9 for _ in base]
    pos = 65536 + n*128
    partial = None

    def failed_service(packet):
        # Check each accepted predecessor without constructing observations
        # for the failing slot or advancing a four-slot history.
        need(slot < 4 and not any(packet[14+10*slot:]))
        indices = set()
        for i in range(slot+1):
            p = 4+10*i
            seq,index,width,info,cap,offset,en,run,raw,value = packet[p:p+10]
            tries = info & 255
            odd,changed,last = (info >> shift & 255 for shift in (8,16,24))
            need(1 <= tries <= 8 and not info >> 32 and not odd & changed and not last & ~changed)
            if i == slot:
                need(tries == attempt)
                if tries == 8 and (odd | changed) == 255:
                    first, final = seq & 0xffffffff, seq >> 32
                    need(error == 0)
                    if odd & 128:
                        need(first == final and first & 1 and
                             (index,width,cap,offset,en,run,raw,value) == (MAX,)*8)
                    else:
                        need(not first & 1 and first != final and
                             (final & 1) == (last >> 7))
                    return
            need((odd | changed) == (1 << (tries-1))-1)
            if i == slot:
                return
            need(seq >> 32 == seq & 0xffffffff and not seq & 1)
            seq >>= 32
            need(cap == 1 and 1 <= width <= 64 and index not in indices and
                 0 < index <= (4 if group or i < 3 else 8))
            indices.add(index)
            need(hist.mapping.get(i,(index,width)) == (index,width))
            old = hist.pages[i]
            if old:
                need(0 <= seq-old[0] < 2**31 and (seq != old[0] or old == (seq,offset,en,run)))
            e,r = hist.times[i]
            need(0 <= run-r <= en-e)
            sign = 1 << (width-1)
            raw &= 2*sign-1
            need(raw >= hist.raw[i] and ((raw ^ sign)-sign+offset) & MAX == value >= hist.last[i])

    def failed_audit(pos, side):
        packet = v.SNAP.unpack_from(x,pos)
        a,b,c,d = packet[:4]
        need(hist.end <= a <= b < c <= d < MAX, U)
        failed_service(packet)
        stat = stats[2+side]
        stat[0] += 1
        stat[2] += sum((info & 255)-1 for info in packet[7::10] if info)
        stat[3] += d-a > 1000
        stat[4] = max(stat[4],d-a)
        stat[5+bisect_left(edges,d-a)] += 1

    def direct(j):
        off = 984 + 840*j
        state, begin, end, size, err = words(x, off, 5)
        if state == 2:
            read_direct(x, j, hist, stats)
            return None
        need(state == 1 and j+1 == directs)
        brackets, = words(x, off+128, 1)
        need(brackets in ((0,) if j in (0, 5) else (1, 2)))
        need(not any(x[off+136+352*brackets:off+840]))
        need((size == MAX) == bool(err))
        if size != MAX:
            need(size <= 88 and not any(x[off+40+size:off+128]))
        if brackets and begin == MAX:
            need(brackets == 1 and end == MAX and size == err == 0)
            if slot < 4:
                failed_audit(off+136, 0)
            return U
        if brackets:
            hist.snap(snap(x, off+136, stats[2]))
            need(hist.end <= begin, U)
        if size in (0, MAX) or err or begin >= end:
            return U
        if size != 88:
            return I
        # A valid full read can precede a failed post-service. Reuse the
        # normal history for accepted portions, without accepting a torn slot.
        payload = words(x, off+40, 11)
        if payload[0] != 4 or payload[4::2] != tuple(hist.ids):
            return I
        if any(y < z for y,z in zip(payload[3::2],hist.last)) or (j == 0 and any(payload[3::2])):
            return I
        if brackets == 2:
            need(MAX not in payload)
            if strict:
                need(payload[1] == payload[2])
            # A full direct packet supplies the count floor even when the
            # post-service stops before its last slot.
            hist.last = list(payload[3::2])
            hist.end = end
            e,r = hist.times[0]
            need(0 <= payload[2]-r <= payload[1]-e)
            if slot < 4:
                failed_audit(off+488, 1)
            else:
                hist.snap(snap(x,off+488,stats[3]))
        return U

    for j in range(min(3, directs)):
        partial = direct(j)
    for i in range(n):
        row = v.ROW.unpack_from(x, 65536+128*i)
        k, _ = mapping[i]
        flags, offset, enter, start, entered, leave, stop, left = row[6:14]
        selected = bits[i]
        need(row[:6] == (i, *keys[i], k) and row[14:] == (generation, generation << 32 | i+1))
        need(flags < 256 and flags & 1 == selected and offset == (pos if selected else MAX))
        need(hist.end <= enter < MAX, U)
        final = not before_row and i+1 == n and stage in (9, 10, 11)
        if final and reason & 512:
            need(flags == (199 if selected else 66))
        if not final:
            need(flags == (207 if selected else 66) and i < committed)
        if i < committed:
            need(flags == (207 if selected else 66))
            need(stop <= left < MAX or final and reason & 4, U)
        else:
            need(final and left == MAX)
        if stage == 9 and final and not flags & 32:
            need(flags in (0, 1, 5))
            need(start == entered == MAX or (reason & 4 and not enter <= start <= entered < MAX))
        elif flags & 32:
            need(final and stage == 9 and reason & 8 and not flags & 2)
        else:
            need(enter <= start <= entered < MAX and (not selected or flags & 4))
        if flags & 64:
            need(entered <= leave <= stop < MAX)
        else:
            need(leave == stop == MAX and not flags & (2 | 8 | 16 | 128))
        if flags & 16:
            need(final and not flags & 2)
        if flags & 128:
            need(flags & 199 == 199)
        if flags & 8:
            need(flags == 207)
        z = sums[k]
        if i < committed or flags & 8:
            z[0] += 1
            z[1] += stop-start
        if selected:
            for side in range(1 + bool(flags & 128)):
                need(pos+352 <= len(x))
                packet = list(v.SNAP.unpack_from(x, pos))
                pos += 352
                a, lo, hi, d = packet[:4]
                need(a >= (stop if side else enter), U)
                if d != MAX and not reason & 4:
                    need(d <= (left if side else start), U)
                stat = stats[side]
                stat[0] += 1
                published = bool(flags & (8 if side else 4))
                stat[1] += published
                if lo == hi == MAX:
                    need(0 < a <= d < MAX, U)
                    need(final and not published and not any(packet[4:]) and reason & 10)
                    continue
                timed = a <= lo < hi <= d < MAX
                if timed:
                    stat[2] += sum((q & 255)-1 for q in packet[7::10] if q)
                    stat[3] += d-a > 1000
                    stat[4] = max(stat[4], d-a)
                    stat[5+bisect_left(edges, d-a)] += 1
                else:
                    need(final and reason & 4)
                if not published:
                    need(final and reason & (64 | 512 | 16 | 4))
                    if slot != MAX:
                        # The failing slot and untouched suffix are delimited
                        # by stop_evidence. No complete snapshot was accepted.
                        need(not reason & 512)
                        failed_service(packet)
                        continue
                    # Addition and zero-cycle checks follow an accepted read.
                    need(side or reason & 4)
                # A failed closing clock cannot undo an earlier release.
                if not timed:
                    packet[3] = hi
                for p in range(4, 44, 10):
                    need(packet[p] >> 32 == packet[p] & 0xffffffff)
                    packet[p] >>= 32
                    info = packet[p+3]
                    retries = (info & 255)-1
                    odd, changed, last = (info >> shift & 255 for shift in (8,16,24))
                    need(info >> 32 == 0 and 0 <= retries < 8 and
                         odd | changed == (1 << retries)-1 and not odd & changed and not last & ~changed)
                    packet[p+3] = retries
                values = hist.snap(packet)
                if not published:
                    # History includes this service. The stratum, pair and
                    # release totals include published exits only.
                    if reason & 512:
                        need(hist.verdict() == v.OK)
                        deltas = [a-b for a,b in zip(values,before)]
                        # Synthetic injection restores the previous totals.
                        # At least one addition must be able to wrap.
                        need(exit_reason(MAX,stop-start,[MAX]*4,deltas,z[8],group) == 512)
                    continue
                if not side:
                    before = values
                else:
                    z[2] += 1
                    z[3] += stop-start
                    z[8] += 1
                    for j in range(4):
                        z[4+j] += values[j]-before[j]
        if i < committed and stop <= left < MAX:
            hist.end = left
    need(pos == len(x) and pairs == sum(z[8] for z in sums))
    need(x[6024:19464] == b''.join(key+Q(*z) for key,z in zip(base,sums)))
    need(x[19464:19960] == b''.join(Q(*z) for z in stats[:2]))
    for j in range(3, directs):
        partial = direct(j)
    if strict:
        need(hist.verdict() == v.OK)
    if partial is None or strict or (slot < 4 and partial == U):
        need(x[19960:20456] == b''.join(Q(*z) for z in stats[2:]))
    if reason & 4 or partial == U:
        return U
    if partial == I or reason & (8 | 32 | 256 | 512):
        return I
    if reason & 64:
        return U
    verdict = hist.verdict()
    return U if verdict == v.OK else verdict


def classify(x, t, seen, run, results, unused=None):
    need(len(x) >= 65536, U)
    if words(x, 128, 1)[0]:
        need(words(x, 24, 1)[0] == t and unused is not None, U)
        try:
            status = stopped(x, unused, seen, run)
        except ValueError as exc:
            if str(exc) == 'unused suffix':
                return dict(status=U)
            raise
        return dict(status=status)
    return record(x, t, seen, run, results)


def verify(root,n,rows,supervised_pin=None):
    return _verify_records(root,n,rows,supervised_pin,(2,0,0,3,1))


def _verify_records(root,n,rows,supervised_pin,topology):
    pin,results,(source,sink,done,samples,quiet)=manifest(root,n,supervised_pin)
    deadline = DEADLINE if supervised_pin is None else words((root/'run.bin').read_bytes(),-8,1)[0]
    seen=set(); previous=lastT=lastP=0
    tid=words(samples,24,1)[0]
    need(0<tid<2**31,U)
    with (root/'out/records.bin').open('rb') as f:
        for t,key in enumerate(v.tasks[:n]):
            a=t*56; b=t*64
            item = done[t]
            need(words(source,a,2)==(t,t+1) and source[a:a+56]==sink[b:b+56],U)
            length=words(source,a+16,1)[0]
            need(length<=v.CAP)
            x=f.read(length)
            need(len(x)==length and length>=65536 and H(x)==source[a+24:a+56],U)
            origin,_,_,_,stamp,thr,proc,preT,preP=words(x,448,9)

            # Stage 20 is a transfer failure, irrespective of the immutable
            # acquisition status. Its detailed evidence is checked separately.
            need(words(item,16,2)==(0,0),U)
            stopped_task = words(x,128,1)[0] != 0
            need(not stopped_task or t+1 == n,U)
            need(item[-8:] == Q(int(stopped_task)),U)
            if t == 0:
                published = words(x,376,1)[0] != 0
                need((root/'out/results.bin').exists() == published,U)
                need(published or stopped_task,U)
            if t+1 == n:
                need(not f.read(1),U)
            recv,release,te,pe,end=words(item,32,5)
            need(words(sink,b+56,1)[0]==recv and previous<=origin<=origin+stamp<=recv<=release<=end,U)
            clocks(origin,stamp,thr,proc,preT,preP,te,pe,recv,release,end)
            need(lastT<=thr<=preT<=te and lastP<=proc<=preP<=pe,U)
            lastT,lastP=te,pe
            teardown(x,item)
            # A single ordered stream across cell boundaries, including both
            # samples and both quiet intervals. Equal touching edges are legal.
            def quiet_edge(side,prior):
                block,label,_=key
                q=words(quiet,48*(2*(t//8)+side),6)
                clocks(q[4],q[5])
                need(prior<=q[4] and q[5]-q[4]>=200000000,U)
                need(q[:4]==(block&MAX,v.orders[block+1].index(label),ord(label)-65,side))
                return q[5]
            if t%8==0:
                previous=quiet_edge(0,previous)
            for phase in (0,1):
                off=(2*t+phase)*107
                sample=words(samples,off+16,1)[0]
                clocks(sample)
                need(end<=sample if phase else previous<=sample<=origin,U)
                need(samples[off:off+107]==Q(t,phase,sample,tid,*topology)+V([2])+text("CLOCK_MONOTONIC_RAW"))
                previous=sample
            if t%8==7 and not stopped_task:
                previous=quiet_edge(1,previous)
            need(previous<=deadline,U)
            need(words(x,552,4)==(tid,2*t,2*t+1,0))
            if stopped_task and words(x,376,1)[0]:
                need(x[376:448] == Q(38)+results)
            row=classify(x,t,seen,pin,results,range(n,1568))
            if "bounds" not in row:
                return row["status"] if t+1==n else U
            row.update(wall=end-origin,thread=te-thr,process=pe-proc,threadTransfer=te-preT,
                       processTransfer=pe-preP,outside=end-origin-row['bounds'][1])
            rows[key]=row
            if row['status']!=v.OK:
                need(t+1 == n,U)
                return row['status']
        need(not f.read(1),U)
    return v.OK
if __name__=='__main__':
    start=monotonic()
    out={}
    try:
        status=verify(Path(sys.argv[1]),1568,out)
    except (ValueError,OSError,struct.error,IndexError) as exc:
        status=I if str(exc)==I else U
        print('failed at',len(out),repr(exc))
    replayed=monotonic()
    payload=v.export(out,status)
    target=Path(sys.argv[2])
    target.write_bytes(payload)
    print(status,len(out),len(payload),H(payload).hex(),'decode_s',replayed-start,
          'score_export_s',monotonic()-replayed,'peak_KiB',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    if status!=v.OK:sys.exit(1)
