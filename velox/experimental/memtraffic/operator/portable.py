"""Guarded local fake rehearsal. Separate diagnostic domain and external target pin."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from approval import CAP
from provenance import (digest, frame, inventory_source, observe, require, text,
                        verify_run)
from seal import Q, V
import sf1_identity
import supervise
from test_approval import sign_test
from transport import raw, vector
from terminal_evidence import terminal, CLEAN

DOMAIN = b'C68B/portable-fake/v1\0'
FAKE = 'b20e9b7a3b903fc4fec198562efb9002b7799ed95e66e323e48afb41fb86e5ab'
VERIFY = 'e401f71b5f222eb118922ae1dc1ffbdec27d658dc75f9d0771fab0c66072dc68'
NOTICE = 'fake counters, arithmetic only'


def observed(sysfs=Path('/sys')):
    """The path argument is only for unit fixtures. Launch always uses /sys."""
    cpus = sysfs/'devices/system/cpu'
    cpu = cpus/'cpu2'
    node, = cpu.glob('node[0-9]*')
    smt = (cpu/'topology/thread_siblings_list').read_text().strip()
    sibling = sibling_of(smt)
    online = int((cpus/f'cpu{sibling}/online').read_text()) if sibling else 1
    uname = os.uname()
    return dict(cpu=2,node=int(node.name[4:]),
                package=int((cpu/'topology/physical_package_id').read_text()),
                sibling=sibling,online=online,smt=smt,host=uname.nodename,
                kernel=uname.release,microcode=(cpu/'microcode/version').read_text().strip())


def sibling_of(smt):
    chunks = smt.split(',')
    if len(chunks)==1:
        a,b = map(int,smt.split('-'))
        require(b==a+1,'SMT range')
    else:
        a,b = map(int,chunks)
    require(0 <= a < b and 2 in (a,b), 'SMT pair')
    return b if a==2 else a


def create(path, booking, duration=CAP):
    values = dict(observed(),booking=booking,panel=0,clock='CLOCK_MONOTONIC_RAW',
                  duration_ns=duration,source=digest(inventory_source()).hex())
    data = json.dumps(values,sort_keys=True).encode()
    pin = digest(data).hex()
    parse(data,pin)
    with path.open('xb') as out:
        out.write(data)
    with Path(str(path)+'.sha256').open('x') as out:
        out.write(pin+'  '+path.name+'\n')
    return pin


def parse(data,pin):
    require(digest(data).hex()==pin, 'expected-target SHA')
    values = json.loads(data)
    require(json.dumps(values,sort_keys=True).encode()==data, 'canonical target')
    fixed = dict(cpu=2,node=0,package=0,online=1,panel=0,clock='CLOCK_MONOTONIC_RAW')
    for k,x in fixed.items():
        require(type(values[k]) is type(x) and values[k]==x,k)
    names = {'smt','host','kernel','microcode','booking','source'}
    for k in names:
        text(values[k])
    require(set(values)==set(fixed)|names|{'duration_ns','sibling'}, 'target fields')
    require(type(values['sibling']) is int and values['sibling']==sibling_of(values['smt']),
            'sibling')
    require(type(values['duration_ns']) is int and 0 < values['duration_ns'] <= CAP,'duration')
    return values


def topology(values):
    return Q(*(values[k] for k in ('cpu','node','package','sibling','online')))


def fields(values):
    return {k:values[k] for k in ('host','kernel','smt','microcode','booking',
                                  'panel','clock','source')}


def projection(values,pin,start):
    return DOMAIN+bytes.fromhex(pin)+Q(start)+frame(values,projection=True)


def signatures(root,verifier,body):
    require(digest(verifier.read_bytes()).hex()==VERIFY, 'verifier')
    envelope = (root/'approval.bin').read_bytes()
    require(len(envelope)==len(body)+128 and envelope[:-128]==body and
            body==(root/'projection.bin').read_bytes(), 'projection')
    keys = [root/f'reviewer{i}.pub' for i in range(2)]
    public = [subprocess.check_output(['openssl','pkey','-pubin','-in',key,
                                       '-outform','DER']) for key in keys]
    require(public[0]!=public[1], 'duplicate reviewer')
    with tempfile.TemporaryDirectory(dir=os.environ['C68B_SCRATCH']) as d:
        msg = Path(d)/'signed'
        for key,sig in zip(keys,(envelope[-128:-64],envelope[-64:])):
            msg.write_bytes(sig+body)
            subprocess.run([verifier,key,msg],check=True)
    return envelope


class Target:
    def __init__(self,root,pin,cell):
        self.root,self.pin,self.cell = root,pin,cell
        self.prefix = [],[],[]
        self.exits = None
        self.deadline = None
        self.path = root/'target.json'
        self.values = parse(self.path.read_bytes(),pin)

    def cleanup_record(self):
        producer,sink = self.exits
        data = json.dumps(dict(producer=producer,sink=sink),separators=(',',':'))+'\n'
        with (self.root/'cleanup.json').open('xb') as out:
            out.write(data.encode())

    def check(self):
        require(digest(self.path.read_bytes()).hex()==self.pin,'target swapped')
        for key,x in observed().items():
            require(self.values[key]==x,'observed '+key)
        require(not (self.root/'ABORT').exists(),'operator abort')
        require(self.deadline is None or raw()<self.deadline,'expired')

    def bind(self,root,pid,binary,verifier,workload):
        self.check()
        return sf1_identity._bind(root,pid,binary,verifier,workload,self.issue)

    def issue(self,root,artifacts,inputs,pid,unused,verifier):
        start = raw()
        self.deadline = start+self.values['duration_ns']
        def snapshot():
            return observe(artifacts,inputs,f'/proc/{pid}/exe',self.values['booking'],
                           0,self.deadline,pid)
        values,retained = snapshot()
        require(values['binary'].hex()==FAKE and retained['topology']==topology(self.values)
                and fields(values)==fields(self.values),'observed identity')
        for name,data in retained.items():
            (root/(name+'.bin')).write_bytes(data)
        (root/'source.inventory').write_bytes(inventory_source())
        body = projection(values,self.pin,start)
        message = root/'projection.bin'
        message.write_bytes(body)
        sign_test(root,message,body)
        envelope = signatures(root,verifier,body)
        require(snapshot()==(values,retained),'drift')
        run = frame(dict(values,approvals=digest(envelope)))
        (root/'run.bin').write_bytes(run)
        self.check()
        return verify_run(run,values,envelope)


def _child(root,build,path,pin,mode):
    require(os.getpgrp()==os.getpid() and 'C68B_KEY_SCRATCH' in os.environ,
            'watchdog required')
    target = None
    try:
        (root/'target.json').write_bytes(path.read_bytes())
        target = Target(root,pin,mode=='cell')
        target.check()
        require(digest((build/'fake').read_bytes()).hex()==FAKE,'fake ELF')
        require(mode in ('full','cell',*supervise.FAULTS),'mode')
        supervise._launch(root,build,'' if mode in ('full','cell') else mode,target)
        target.check()
        require(mode=='full','transport '+mode)
        # collect wrote end.bin and reaped both children. Only after the final
        # target check may cleanup and terminal success be published, in order.
        target.cleanup_record()
        require((root/'cleanup.json').read_bytes()==CLEAN,'cleanup')
        with (root/'terminal.success').open('xb') as out:
            out.write(terminal(root))
    except Exception as exc:
        if target and target.exits and not (root/'cleanup.json').exists():
            target.cleanup_record()
        done,samples,quiet = target.prefix if target else ([],[],[])
        for name,rows in [('completion',done),('samples',samples),('quiet',quiet)]:
            (root/(name+'.prefix')).write_bytes(vector(rows))
        # A task admitted but missing its completion is not unused.
        admitted = (len(samples)+1)//2
        (root/'unused.bin').write_bytes(V(range(admitted,1568)))
        report = dict(notice=NOTICE,status='UNRESOLVED',reason=str(exc),completed=len(done),
                      admitted=admitted,unused=1568-admitted)
        (root/'abort.json').write_text(json.dumps(report))
        print(report)
        raise
    print(NOTICE,'complete, pending replay')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command',required=True)
    pin = commands.add_parser('pin')
    pin.add_argument('path',type=Path)
    pin.add_argument('booking')
    pin.add_argument('--duration-ns',type=int,default=CAP)
    run = commands.add_parser('launch',aliases=['_child'])
    run.add_argument('root',type=Path)
    run.add_argument('build',type=Path)
    run.add_argument('path',type=Path)
    run.add_argument('sha')
    run.add_argument('--mode',default='full')
    args = parser.parse_args()
    if args.command=='pin':
        print(create(args.path,args.booking,args.duration_ns))
    else:
        if args.command=='_child':
            _child(args.root,args.build,args.path,args.sha,args.mode)
        else:
            from portable_watchdog import run
            raise SystemExit(run(args.root,args.build,args.path,args.sha,args.mode))
