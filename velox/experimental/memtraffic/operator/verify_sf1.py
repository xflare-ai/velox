"""Offline verification of supervised synthetic SF1, separate from archive mode."""
import errno
import json
import os
from pathlib import Path
import platform
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory

import replay
from approval import DOMAIN, CAP
from provenance import (HASHES, digest, frame, inventory, inventory_source,
                        require, topology, verify_run)
from seal import Q, V, calls, orders, v
from sf1_identity import BUILDER
from supervise import FAULTS, STOPS
from transport import U, receipt, vector


def check_source(data, build):
    if data == inventory_source():
        return
    # These signed synthetic runs predate this verifier. Verify their
    # original bytes independently of the checkout used for analysis.
    require(digest(data).hex() in {
        'd5acc8b70424e486c582ea7ff221b467689a5f4ccab5a2b037500c62b8465dcf',
        'a4a419e2a78f80d7a64e23b446e63cdeaa7ad780348b55f219b8d7791d73ca41',
    }, 'source inventory')
    sources = build.parent/'bundle/velox/experimental/memtraffic/operator'
    count, = struct.unpack_from('<I', data)
    pos = 4
    for _ in range(count):
        size, = struct.unpack_from('<I', data, pos)
        pos += 4
        name = Path(data[pos:pos+size].decode()).name
        pos += size
        saved = (sources/name).read_bytes()
        require(data[pos:pos+40] == Q(len(saved))+digest(saved), name)
        pos += 40
    require(pos == len(data), 'source EOF')


def attest(root,build):
    def read(name):
        return (root/name).read_bytes()
    run = read('run.bin')
    envelope = read('approval.bin')
    body = read('projection.bin')
    require(envelope[:-128] == body, 'envelope')
    with TemporaryDirectory(dir=os.environ.get('C68B_SCRATCH',root.parent)) as scratch:
        message = Path(scratch)/'message'
        for i,sig in enumerate([envelope[-128:-64],envelope[-64:]]):
            message.write_bytes(sig+body)
            subprocess.run([build/'verify-test',root/f'reviewer{i}.pub',message],check=True)
    require(read('reviewer0.pub') != read('reviewer1.pub'),'duplicate test key')
    values = {k:digest(read(k+'.bin')) for k in HASHES if k not in ('binary','approvals')}
    topo,smt,micro = topology()
    deadline, = struct.unpack('<Q',run[-8:])
    check_source(read('source.inventory'), build)
    values.update(version=3,source=digest(read('source.inventory')).hex(),
                  binary=digest((build/'fake').read_bytes()),smt=smt,microcode=micro,
                  kernel=platform.release(),clock='CLOCK_MONOTONIC_RAW',
                  booking='synthetic-unbooked-sf1',host=platform.node(),panel=0,
                  deadlineRaw=deadline)
    require(body.startswith(DOMAIN+frame(values,projection=True)),'projection')
    start,end,utc,raw = struct.unpack('<4Q',body[-32:])
    require(start<=utc<end and 0<deadline-raw<=CAP and utc+deadline-raw<=end,'window')
    require(read('builder.bin') == read('out/builder.json') and
            values['builder'].hex() == BUILDER, 'builder')
    require(read('reference.bin') == read('reference.json') and
            values['sql'].hex() == json.loads(read('reference.json'))['sql_sha256'],'SQL')
    require(read('calls.bin')==calls and read('policy.bin')==v.policy and
            read('orders.bin')==orders and read('draws.bin')==
            (Path(os.environ['C68B_SEAL'])/'draws.bin').read_bytes(),'plan')
    require(read('topology.bin')==Q(*topo) and read('masters.bin')==
            digest(b'order')+digest(b'select')+replay.text('synthetic deterministic'),'seal')
    for name in ('before.maps','after.maps'):
        paths = [z[5] for line in read(name).decode().splitlines()
                 if len(z:=line.split(maxsplit=5))==6 and 'x' in z[1] and z[5].startswith('/')]
        require(inventory(paths)==read('libraries.bin'),'loaded libraries')
    data = Path(os.environ['C68B_DATA']).resolve()
    paths = [data/table/'part-00000.parquet' for table in ('item','date_dim','store_sales')]
    require(read('inputs.bin')==inventory(paths+[data.parent/'velox-sf1.sha256',
                                               data.parent/'ds.jsonl']),'inputs')
    return verify_run(run,values,envelope)


def stopped(root,build,fault):
    pin = attest(root,build)
    transfer_evidence(root,pin,fault)


def transfer_evidence(root,pin,fault):
    require(fault in FAULTS,'unknown fault')
    out = root/'out'
    def read(name):
        return (out/name).read_bytes()
    source = read('records.bin')
    sink = read('sink.raw')
    length = {'partial':len(source)//2,'write':4096}.get(fault,len(source))
    if fault == 'eintr-send':
        require(0 < len(sink) < len(source),'interrupted send prefix')
        length = len(sink)
    require(len(source)==v.BASE+704*292 and source[136:168]==pin and
            source[128:136]==Q(0) and sink==source[:length],'source preserved')
    parts = [read(k+'.bin') for k in ('source','sink','completion','samples','quiet')]
    src,dst,done,samples,quiet = parts
    require((root/'end.bin').read_bytes()==pin+b''.join(map(digest,parts))+Q(1)+
            V(range(1,1568))+Q(0,1),'end')
    require(src==vector([receipt(0,source)]) and dst==vector([receipt(0,sink)+dst[-8:]]),'copies')
    task,g,stage,err,recv,release,te,pe,end = struct.unpack_from('<9Q',done,4)
    expected = {'timeout':errno.EAGAIN,'write':errno.EBADF,
                'eintr-send':errno.EINTR,'eintr-receive':errno.EINTR}.get(fault,0)
    require((task,g,stage,err,recv,release)==(0,1,20,expected,U,U),'transfer')
    require(done==vector([done[4:76]+vector([Q(s,i,0) for s in (17,18)
                        for i in (3,2,1,0)])+digest(b'')+Q(1)]),'teardown')
    # Validate the retained record with a fresh history even though the
    # transfer verdict cannot be scored. A new end digest is not sufficient.
    _,results,_ = replay.manifest(root,1,pin)
    require(read('results.bin') == (root/'expected.bin').read_bytes(),'results')
    row = replay.record(source,0,set(),pin,results)
    require(row['status'] == v.OK,'retained acquisition')
    pids = list(map(int,(root/'pids').read_text().split()))
    require(len(pids)==len(set(pids))==3,'processes')
    pid = pids[1]
    require(0 < pid < 2**31 and source[552:584]==Q(pid,0,1,0),'owner')
    origin,_,_,_,serialized,ts,ps,tp,pp = struct.unpack_from('<9Q',source,448)
    first,last = [struct.unpack_from('<Q',samples,k)[0] for k in (20,127)]
    topo = (root/'topology.bin').read_bytes()
    require(samples==vector([Q(0,phase,t,pid)+topo+V([2])+replay.text('CLOCK_MONOTONIC_RAW')
                              for phase,t in enumerate((first,last))]),'samples')
    a,b = struct.unpack_from('<QQ',quiet,36)
    block,label,_ = v.tasks[0]
    require(quiet==vector([Q(block,v.orders[block+1].index(label),ord(label)-65,0,a,b)]),'quiet')
    deadline, = struct.unpack_from('<Q',(root/'run.bin').read_bytes(),-8)
    require(0<a and b-a>=200000000 and b<=first<=origin<=origin+serialized<=end<=last<deadline and
            ts<=tp<=te<U and ps<=pp<=pe<U,'clocks')
    stamp, = struct.unpack_from('<Q',dst,60)
    ack = receipt(0,sink)
    if fault in ('corrupt','reorder'):
        require(origin+serialized<=stamp<=last,'sink time')
        wire = ack[:-1]+bytes([ack[-1]^1]) if fault=='corrupt' else Q(1,2)+ack[16:]
        expected_ack = Q(0)+wire
    else:
        require(stamp==U,'absent sink time')
        expected_ack = {'write':Q(errno.EBADF),'lost':Q(0)+ack[:24]}.get(fault,b'')
    require(read('ack-prefix.bin')==expected_ack,'fault-specific acknowledgement')
    try:
        status = replay.verify(root,1,{},pin)
    except ValueError as exc:
        status = str(exc)
    require(status==v.U,'verdict')
    print(fault,status,'stage',stage,'errno',err,'source',len(source),'sink',len(sink))


def acquisition(root,build,fault):
    acquisition_evidence(root,attest(root,build),fault)


def overflow_cause(x, fault):
    # Replay validates reconstruction first. Read the last selected pair
    # using its actual row offset and the restored committed prefix.
    rows, = replay.words(x,96,1)
    row = v.ROW.unpack_from(x,65536+128*(rows-1))
    k,pos,start,stop = row[5],row[7],row[9],row[12]
    before = v.SNAP.unpack_from(x,pos)[13::10]
    after = v.SNAP.unpack_from(x,pos+352)[13::10]
    deltas = [b-a for a,b in zip(before,after)]
    z = replay.words(x,6024+160*k+88,9)
    sums = list(z[4:8])
    active = z[1]
    if fault == 'counter-overflow':
        require(deltas[0] > 0,'zero injected counter delta')
        sums[0] = U
    else:
        require(stop > start,'zero injected elapsed')
        active = U
    require(replay.exit_reason(active,stop-start,sums,deltas,z[8],replay.words(x,88,1)[0])
            == 512,'wrap precedence')


def acquisition_evidence(root,pin,fault):
    require(fault in STOPS,'stop fixture')
    out = root/'out'
    n = 8 if fault == 'eighth' else 1
    subprocess.run(['cmp',out/'records.bin',out/'sink.raw'],check=True)
    source = (out/'source.bin').read_bytes()
    offset = sum(struct.unpack_from('<Q',source,20+56*t)[0] for t in range(n-1))
    with (out/'records.bin').open('rb') as f:
        f.seek(offset)
        x = f.read()
    stage,reason,want = strict_acquisition(x,pin,fault,n)
    rows = {}
    verdict = replay.verify(root,n,rows,pin)
    require(verdict == want and len(rows)==n-1,'stop verdict')
    print(fault,verdict,'stage',stage,'reason',reason,'attempted',n)


def strict_acquisition(x,pin,fault,n=1):
    h = replay.words(x,96,5)
    stage,error,nd,nrows,ns,token,slot,attempt,reason = replay.words(x,20456,9)
    if fault in ('first-open','partial-open','eighth'):
        mask = 3 if fault=='partial-open' else 0
        require(replay.words(x,936,6)==(mask,mask,0,0,mask,mask),'open prefix')
        require((stage,error,reason)==(2,errno.EBUSY,1) and h==(0,0,0,0,1),'refusal')
        want = 'REFUSED'
    else:
        require(replay.words(x,936,6)==(15,15,1,1,15,15),'callback lifecycle')
        require((error,slot,attempt)==(0,U,U),'callback failure location')
        overflow = fault.endswith('overflow')
        require((stage,reason)==((11,512) if overflow else (9,8)),'reason')
        require(h==(nrows,ns,nrows-1,0,2) and ns==(2 if overflow else 1),'partial commit')
        require(replay.words(x,65536+128*(nrows-1)+48,1)==((199 if overflow else 1),),
                'release flags')
        want = v.I
    require(replay.words(x,24,1)==(n-1,), 'task')
    require(replay.validate_stop(x,range(n,1568),run=pin,strict=True)==want,'strict prefix')
    if fault.endswith('overflow'):
        overflow_cause(x, fault)
    return stage,reason,want


def complete(root,build,baseline,target):
    pin = attest(root,build)
    out = root/'out'
    subprocess.run(['cmp',out/'records.bin',out/'sink.raw'],check=True)
    rows = {}
    status = replay.verify(root,1568,rows,pin)
    require(status==v.OK and len(rows)==1568,'replay')
    data = v.export(rows,status)
    target.write_bytes(data)
    old,new = json.loads(baseline.read_bytes()),json.loads(data)
    stable = ('J','X','flags','mask','status','sums')
    require(old['status']==new['status'] and old['unused']==new['unused']==[],'complete')
    for a,b in zip(old['rows'],new['rows'],strict=True):
        require(all(a[k]==b[k] for k in stable) and a['within'][:4]==b['within'][:4],
                'deterministic fields')
    print(status,len(rows),'export',digest(data).hex(),'stable',stable,'within[:4]')
    for key in ('wall','thread','process','threadTransfer','processTransfer'):
        print(key,sum(r[key] for r in rows.values()))
    print('records',(out/'records.bin').stat().st_size)


if __name__ == '__main__':
    root,build = map(Path,sys.argv[1:3])
    if len(sys.argv)==3:
        for fault in FAULTS:
            stopped(root/fault,build,fault)
        for fault in STOPS:
            acquisition(root/fault,build,fault)
    else:
        complete(root,build,Path(sys.argv[3]),Path(sys.argv[4]))
