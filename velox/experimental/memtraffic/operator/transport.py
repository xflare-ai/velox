"""Synthetic archive transport. Never invokes the operator or opens events."""
from multiprocessing import get_context
from pathlib import Path
import os
import socket
import struct
import time

from provenance import digest, require, topology, text
from suffix import validate_suffix

U = 2**64-1


def q(*values):
    return struct.pack(f'<{len(values)}Q', *values)


def vector(items):
    return struct.pack('<I',len(items)) + b''.join(items)


def raw():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def read_exact(sock, size):
    buf = bytearray()
    while len(buf) < size:
        block = sock.recv(size-len(buf))
        if not block:
            break
        buf.extend(block)
    return bytes(buf)


def receipt(t, data):
    return q(t,t+1,len(data)) + digest(data)


def sink(root, link, count, fault):
    inventory = []
    with (root/'sink.raw').open('xb') as retained:
        for t in range(count):
            size, = struct.unpack('<Q',read_exact(link,8))
            require(65536 <= size <= 1344128, 'length')
            data = read_exact(link,size)
            retained.write(data)
            retained.flush()
            ack = receipt(t, data)
            stamp = U
            if len(data) != size or fault == 'drop':
                link.shutdown(socket.SHUT_WR)
            else:
                if fault == 'corrupt':
                    ack = ack[:-1]+bytes([ack[-1]^1])
                if fault == 'reorder':
                    ack = q(t+1)+ack[8:]
                if fault == 'delay':
                    time.sleep(.25)
                try:
                    link.sendall(ack)
                    stamp = raw()
                    link.sendall(q(stamp))
                except BrokenPipeError:
                    # A late peer may already have recorded a timeout.
                    stamp = U
            inventory.append(receipt(t,data)+q(stamp))
            if fault:
                break
    (root/'sink.bin').write_bytes(vector(inventory))


def producer(root, archive, control, link, pin, count, fault):
    os.sched_setaffinity(0,{2})
    source = []
    index = (archive/'out/source.bin').read_bytes()
    control.send(os.getpid())
    with (archive/'out/records.bin').open('rb') as records, (root/'source.raw').open('xb') as local:
        for t in range(count):
            require(control.recv() == t, 'barrier')
            origin, thr, proc = raw(), time.thread_time_ns(), time.process_time_ns()
            entry = index[4+56*t:60+56*t]
            size, = struct.unpack_from('<Q',entry,16)
            data = bytearray(records.read(size))
            require(receipt(t,data) == entry, 'archive')
            # Reframe the replay before hashing. Preserve the archived relative
            # intervals and never attribute them to a new hardware observation.
            data[136:168] = pin
            data[448:456] = q(origin)
            data[552:560] = q(os.getpid())
            duration, = struct.unpack_from('<Q',data,480)
            if raw()-origin < duration:
                time.sleep(max(0,duration-(raw()-origin))/1e9)
            data[488:520] = q(thr,proc,time.thread_time_ns(),time.process_time_ns())
            data[480:488] = q(raw()-origin)
            expected = receipt(t,data)
            source.append(expected)
            local.write(data)
            local.flush()
            link.sendall(q(size))
            link.sendall(data[:size//2] if fault == 'partial' else data)
            if fault == 'partial':
                link.shutdown(socket.SHUT_WR)
            link.settimeout(.1 if fault == 'delay' else 5)
            err = 0
            received = released = U
            try:
                ack = read_exact(link,64)
            except TimeoutError:
                ack = b''
                err = 0  # userspace timeout, no syscall errno
            if len(ack) == 64 and ack[:56] == expected:
                stamp, = struct.unpack_from('<Q',ack,56)
                if origin+struct.unpack_from('<Q',data,480)[0] <= stamp <= raw():
                    received = stamp
                    del data
                    released = raw()
            te, pe, end = time.thread_time_ns(), time.process_time_ns(), raw()
            stage = 20 if received == U else 0
            control.send(q(t,t+1,stage,err,received,released,te,pe,end))
            require(control.recv() == 'observed', 'sample')
            if stage:
                break
    (root/'source.bin').write_bytes(vector(source))
    if stage:
        raise SystemExit(1)


def sample(pid,t,phase):
    stamp = raw()
    topo, _, _ = topology()
    stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()
    affinity = sorted(os.sched_getaffinity(pid))
    require(int(stat[36]) == 2 and affinity == [2] and topo[:3] == (2,0,0), 'owner')
    return q(t,phase,stamp,pid,*topo)+vector([q(i) for i in affinity])+text('CLOCK_MONOTONIC_RAW')


def supervise(root, archive, run, count=1568, fault=''):
    require(count in range(8,1569,8), 'whole cells')
    require(fault in ('','drop','corrupt','reorder','delay','partial'), 'fault')
    root.mkdir()
    pin = digest(run)
    (root/'run.bin').write_bytes(run)
    seal = (root.parent/'authorization/topology.bin').read_bytes()
    require(seal == q(*topology()[0]),'topology drift')
    deadline, = struct.unpack_from('<Q',run,len(run)-8)
    ctx = get_context('spawn')
    owner, child = ctx.Pipe()
    tx, rx = socket.socketpair()
    writer = ctx.Process(target=producer,args=(root,archive,child,tx,pin,count,fault))
    reader = ctx.Process(target=sink,args=(root,rx,count,fault))
    reader.start()
    writer.start()
    child.close()
    tx.close()
    rx.close()
    done, samples, quiet = [], [], []
    from seal import v
    tasks, orders = v.tasks, v.orders
    def rest(t, side):
        block,label,_ = tasks[t]
        a = raw()
        while raw()-a < 200000000:
            time.sleep(max(0,200000000-(raw()-a))/1e9)
        quiet.append(q(block & U,orders[block+1].index(label),ord(label)-65,side,a,raw()))
    try:
        pid = owner.recv()
        require(pid == writer.pid and pid != reader.pid, 'process identity')
        (root/'pids').write_text(f'{os.getpid()} {pid} {reader.pid}\n')
        teardown = (archive/'out/completion.bin').read_bytes()
        for t in range(count):
            if not t%8:
                rest(t,0)
            samples.append(sample(pid,t,0))
            require(samples[-1][32:72] == seal,'before drift')
            owner.send(t)
            require(owner.poll(10), 'producer timeout')
            completion = owner.recv()
            samples.append(sample(pid,t,1))
            require(samples[-1][32:72] == seal,'after drift')
            owner.send('observed')
            # Replay the validated archived teardown, with fresh transfer status.
            history = teardown[76+t*308:272+t*308]
            require(history == vector([q(s,i,0) for s in (17,18) for i in (3,2,1,0)]),'cleanup')
            failed = completion[16:24] == q(20)
            done.append(completion+history+digest(b'')+q(int(failed)))
            if failed:
                break
            if t%8 == 7:
                rest(t,1)
        writer.join(10)
        reader.join(10)
        require(writer.exitcode == int(failed) and reader.exitcode == 0, 'child status')
    finally:
        for p in (writer,reader):
            if p.is_alive():
                p.terminate()
            p.join()
    for name,items in [('completion',done),('samples',samples),('quiet',quiet)]:
        (root/(name+'.bin')).write_bytes(vector(items))
    hashes = b''.join(digest((root/(name+'.bin')).read_bytes())
                      for name in ('source','sink','completion','samples','quiet'))
    suffix = list(range(len(done),1568))
    validate_suffix(suffix,len(done))
    expired = raw() >= deadline
    (root/'end.bin').write_bytes(pin+hashes+q(len(done))+vector([q(i) for i in suffix])+q(expired,1))
    return 'UNRESOLVED' if failed or expired else 'INTACT'
