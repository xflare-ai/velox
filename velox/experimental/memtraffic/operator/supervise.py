"""Guarded synthetic C++ panel. No live launcher."""
from multiprocessing import get_context
from pathlib import Path
import os
import resource
import socket
import struct
import subprocess
import sys
import time

from provenance import digest, require, topology
from seal import v
from sf1_identity import bind, confirm, workload
from transport import U, q, vector, raw, sample, read_exact, receipt

FAULTS = ('partial','drop','corrupt','reorder','timeout','write','lost',
          'eintr-send','eintr-receive')
STOPS = ('first-open','partial-open','callback','eighth',
         'counter-overflow','active-overflow')


def receive(sock, count):
    return struct.unpack(f'<{count}Q', read_exact(sock, count*8))


def retain(out, link, count, fault):
    entries = []
    with (out/'sink.raw').open('x+b') as dst:
        for t in range(count):
            size, = receive(link,1)
            require(65536 <= size <= 1344128, 'size')
            if fault == 'eintr-send':
                time.sleep(.4)
            data = read_exact(link,size)
            start = dst.tell()
            error = 0
            if fault == 'write':
                # Commit one prefix. A real write to the read-only handle
                # fails deterministically without requiring a full filesystem.
                dst.write(data[:4096])
                with (out/'sink.raw').open('rb') as invalid:
                    try:
                        os.write(invalid.fileno(),data[4096:])
                    except OSError as exc:
                        error = exc.errno
                require(error, 'write fault')
            else:
                dst.write(data)
            dst.flush()
            dst.seek(start)
            retained = dst.read(size)
            ack = receipt(t,retained)
            stamp = U
            response = b''
            if error:
                response = q(error)
                link.sendall(response)
            elif len(retained) != size or fault == 'drop':
                link.shutdown(socket.SHUT_WR)
            elif fault == 'eintr-receive':
                time.sleep(.4)
            elif fault == 'timeout':
                time.sleep(2.5)
            elif fault == 'lost':
                response = q(0)+ack[:24]
                link.sendall(response)
                link.shutdown(socket.SHUT_WR)
            else:
                wire = ack
                if fault == 'corrupt':
                    wire = ack[:-1]+bytes([ack[-1]^1])
                if fault == 'reorder':
                    wire = q(t+1,t+2)+ack[16:]
                response = q(0)+wire
                link.sendall(response)
                stamp = raw()
                try:
                    link.sendall(q(stamp))
                except BrokenPipeError:
                    if not fault:
                        raise
            if fault:
                (out/'ack-prefix.bin').write_bytes(response)
            entries.append(ack+q(stamp))
            if fault or error or len(retained) != size:
                break
    (out/'sink.bin').write_bytes(vector(entries))


def collect(root, proc, peer, control, pin, count, stdout, target=None):
    out = root/'out'
    seal = (root/'topology.bin').read_bytes()
    run = (root/'run.bin').read_bytes()
    require(digest(run) == pin, 'signed pin')
    deadline, = struct.unpack('<Q',run[-8:])
    control.sendall(pin)
    done, samples, quiet = [], [], []
    if target:
        target.prefix = done, samples, quiet
    cleanup = True

    def rest(t, side):
        block,label,_ = v.tasks[t]
        a = raw()
        while raw()-a < 200000000:
            time.sleep(max(0,200000000-(raw()-a))/1e9)
        quiet.append(q(block & U,v.orders[block+1].index(label),ord(label)-65,
                       side,a,raw()))

    def observe(t, phase):
        if target:
            target.check()
        observed = sample(proc.pid,t,phase)
        require(observed[32:72] == seal, 'topology drift')
        samples.append(observed)

    for t in range(count):
        if t%8 == 0:
            rest(t,0)
        offset = stdout.tell()
        observe(t,0)
        control.sendall(q(t))
        report = read_exact(control,72)
        observe(t,1)
        task,g,stage,err,recv,release,te,pe,end = struct.unpack('<9Q',report)
        require((task,g)==(t,t+1) and stage in (0,20), 'report')
        k, = struct.unpack('<I',read_exact(control,4))
        require(k <= 8, 'teardown count')
        attempts = [receive(control,3) for _ in range(k)]
        stop, = receive(control,1)
        require(stop in (0,1) and (stage == 0 or stop), 'stop')
        cleanup &= all(not e for _,_,e in attempts)
        output = os.pread(stdout.fileno(),stdout.tell()-offset,offset)
        done.append(report+vector([q(*row) for row in attempts])+digest(output))
        if stop or t+1 == count:
            confirm(root,proc.pid)
        control.sendall(q(t+1))
        if stop:
            break
        if t%8 == 7:
            rest(t,1)
    if target and target.cell:
        peer.join(30)
        require(peer.exitcode == 0 and not stop, 'cell interrupted')
        raise ValueError("cell boundary")
    code = proc.wait(timeout=30)
    peer.join(30)
    require(peer.exitcode == 0 and code == stop, 'process status')
    n = len(done)
    for i in range(n):
        done[i] += q(code if i+1==n else 0)
    for name,items in [('completion',done),('samples',samples),('quiet',quiet)]:
        (out/(name+'.bin')).write_bytes(vector(items))
    parts = [(out/(name+'.bin')).read_bytes() for name in
             ('source','sink','completion','samples','quiet')]
    suffix = vector([q(t) for t in range(n,1568)])
    expired = raw() >= deadline
    (root/'end.bin').write_bytes(pin+b''.join(map(digest,parts))+q(n)+suffix+q(expired,cleanup))
    return n,code


def launch(root, build, fault=''):
    _launch(root,build,fault,None)


def _launch(root, build, fault, target):
    require(fault in ('',*FAULTS,*STOPS), 'fault')
    if not target:
        root.mkdir()
    inputs = workload(root)
    binary = build/'fake'
    count = (8 if fault == 'eighth' else 1) if fault else 1568
    if target and target.cell:
        count = 8
    out = root/'out'
    control, producer = socket.socketpair()
    tx, rx = socket.socketpair()
    control.settimeout(120)
    if fault == 'eintr-send':
        tx.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
    env = dict(os.environ,C68B_MODE='synthetic',C68B_CONTROL_FD=str(producer.fileno()),
               C68B_SINK_FD=str(tx.fileno()),C68B_RUN=str(root/'run.bin'),
               C68B_OUT=str(out),C68B_EXPECTED=str(root/'expected.bin'),
               C68B_STOP_FIXTURE=fault if fault in STOPS else '',
               C68B_INTERRUPT=fault[6:] if fault.startswith('eintr-') else '',
               C68B_PARTIAL_SEND=str(int(fault=='partial')))
    env.pop('C68B_WARM_ONLY',None)
    env.pop('C68B_GOLDEN',None)
    peer = get_context('spawn').Process(target=retain,args=(out,rx,count,fault if fault in FAULTS else ''))
    start = time.monotonic()
    with (root/'stdout').open('x+b') as stdout, (root/'stderr').open('xb') as stderr:
        if target:
            target.check()
        proc = subprocess.Popen(['taskset','-c','2',binary],env=env,stdout=stdout,
                                stderr=stderr,pass_fds=(producer.fileno(),tx.fileno()))
        tx.close()
        producer.close()
        try:
            pid, = receive(control,1)
            peer.start()
            rx.close()
            require(pid == proc.pid and pid != peer.pid, 'owner')
            (root/'pids').write_text(f'{os.getpid()} {pid} {peer.pid}\n')
            pin = (target.bind if target else bind)(root,pid,binary,build/'verify-test',inputs)
            n,code = collect(root,proc,peer,control,pin,count,stdout,target)
        finally:
            control.close()
            if proc.poll() is None:
                # Portable children share the outer watchdog's process group.
                proc.kill()
                proc.wait()
            if peer.is_alive():
                peer.terminate()
            if peer.pid is not None:
                peer.join()
            if target and peer.pid is not None:
                target.exits = (proc.returncode,peer.exitcode)
    print(root, 'elapsed', time.monotonic()-start, 'tasks',n, 'exit',code,
          'child_maxrss_KiB',resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,flush=True)
    require((n,code)==((count,1) if fault else (1568,0)), 'unexpected stop')


if __name__ == '__main__':
    launch(Path(sys.argv[1]),Path(sys.argv[2]),*sys.argv[3:])
