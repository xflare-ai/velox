from transport import *
from test_approval import make_run
import sys


def verify(root, fault, count):
    parts = [(root/(k+'.bin')).read_bytes() for k in
             ('source','sink','completion','samples','quiet')]
    n = 1 if fault else count
    for data,size,length in zip(parts,(56,64,308,107,48),(n,n,n,n*2,1 if fault else n//4)):
        require(data[:4] == struct.pack('<I',length) and len(data)==4+size*length,'framing')
    from seal import v
    auth = root.parent/'authorization'
    run = (root/'run.bin').read_bytes()
    require(run == (auth/'run.bin').read_bytes(), 'authorized run')
    pin = digest(run)
    deadline, = struct.unpack_from('<Q',run,len(run)-8)
    topo = (auth/'topology.bin').read_bytes()
    pids = list(map(int,(root/'pids').read_text().split()))
    require(len(set(pids))==3,'processes')
    require((root/'end.bin').read_bytes() == pin+b''.join(map(digest,parts))+
            q(n)+vector([q(i) for i in range(n,1568)])+q(0,1),'end')
    src,dst,done,samples,quiet = parts
    last = last_thread = last_process = 0
    with (root/'source.raw').open('rb') as a, (root/'sink.raw').open('rb') as b:
        for t in range(n):
            source = src[4+56*t:60+56*t]
            sink = dst[4+64*t:68+64*t]
            x = a.read(struct.unpack_from('<Q',source,16)[0])
            y = b.read(struct.unpack_from('<Q',sink,16)[0])
            require(receipt(t,x)==source and receipt(t,y)==sink[:56] and
                    x[136:168]==pin and x[128:136]==q(0),'retained')
            require(y == (x[:len(x)//2] if fault=='partial' else x),'partial')
            before,after = [struct.unpack_from('<Q',samples,20+107*(2*t+i))[0] for i in (0,1)]
            require(x[552:584]==q(pids[1],2*t,2*t+1,0),'placement')
            for phase,stamp in enumerate((before,after)):
                off = 4+107*(2*t+phase)
                require(samples[off:off+107] == q(t,phase,stamp,pids[1])+topo+
                        vector([q(2)])+text('CLOCK_MONOTONIC_RAW'),'regime')
            task,g,stage,err,recv,rel,te,pe,end = struct.unpack_from('<9Q',done,4+t*308)
            origin,_,_,_,stamp,ts,ps,tp,pp = struct.unpack_from('<9Q',x,448)
            require((task,g,stage,err)==(t,t+1,20 if fault else 0,0),'status')
            require(last <= before <= origin <= origin+stamp <= end <= after and
                    last_thread<=ts<=tp<=te and last_process<=ps<=pp<=pe,'order')
            last_thread,last_process = te,pe
            require(done[76+308*t:312+308*t] ==
                    vector([q(stage,i,0) for stage in (17,18) for i in (3,2,1,0)])+
                    digest(b'')+q(int(bool(fault))),'completion tail')
            if fault:
                require(recv==rel==U and done[-8:]==q(1),'stop')
            else:
                require(origin+stamp <= recv <= rel <= end and q(recv)==sink[56:],'receipt')
            if t%8 in (0,7):
                side = int(t%8==7)
                block,label,_ = v.tasks[t]
                offset = 4+48*(2*(t//8)+side)
                require(quiet[offset:offset+32]==q(block&U,v.orders[block+1].index(label),
                        ord(label)-65,side),'cell')
                lo,hi = struct.unpack_from('<QQ',quiet,36+48*(2*(t//8)+side))
                require(hi-lo>=200000000 and (after<=lo if side else last<=lo and hi<=before),'quiet')
                if side:
                    after = hi
            last = after
        require(last < deadline,'expiry')
        require(not a.read(1) and not b.read(1),'surplus')


if __name__ == '__main__':
    dest,archive,seal,verifier = map(Path,sys.argv[1:5])
    count = int(sys.argv[5])
    dest.mkdir()
    approved_pin = make_run(dest/'authorization',archive,seal,verifier)
    raw_run = (dest/'authorization/run.bin').read_bytes()
    for fault in ('partial','drop','corrupt','reorder','delay',''):
        root = dest/(fault or 'success')
        require(digest(raw_run)==approved_pin,'approval substitution')
        verdict = supervise(root,archive,raw_run,count,fault)
        require(verdict==('UNRESOLVED' if fault else 'INTACT'),'verdict')
        verify(root,fault,count)
        print(root.name,verdict,flush=True)
