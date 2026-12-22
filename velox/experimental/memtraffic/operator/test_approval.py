"""Generate ephemeral test keys only. Retain public evidence, never secrets."""
from approval import *
from provenance import *
from tempfile import TemporaryDirectory
import sys
import signal
from contextlib import contextmanager


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise RuntimeError('accepted mutation')


def make_run(root, archive, seal, verifier):
    root.mkdir()
    artifacts = dict(sql=b'synthetic archive replay', builder=Path(__file__).read_bytes(),
                     reference=(archive/'reference.json').read_bytes(),
                     calls=(Path(os.environ['C68B_REF'])/'calls.bin').read_bytes(),
                     policy=(Path(os.environ['C68B_V2']).parent/'SCORING.md').read_bytes(),
                     orders=(seal/'orders.bin').read_bytes(), draws=(seal/'draws.bin').read_bytes(),
                     masters=(archive/'masters.bin').read_bytes())
    inputs = [archive/'run.bin', archive/'out/source.bin', archive/'end.bin']
    return issue(root, artifacts, inputs, 'self', 'synthetic-replay', verifier)


@contextmanager
def private_keys(root):
    # The outer watchdog also owns the scratch parent in portable mode.
    parent = Path(os.environ.get('C68B_KEY_SCRATCH',root.parent)).resolve()
    require(not parent.is_relative_to(root.resolve()), 'key scratch inside export')
    signals = (signal.SIGTERM,signal.SIGHUP,signal.SIGINT)
    saved = {sig:signal.getsignal(sig) for sig in signals}

    def interrupted(sig, frame):
        raise InterruptedError(f'key issuance interrupted by {sig}')

    old = signal.pthread_sigmask(signal.SIG_BLOCK,signals)
    try:
        for sig in signals:
            signal.signal(sig,interrupted)
        with TemporaryDirectory(dir=parent) as tmp:
            try:
                signal.pthread_sigmask(signal.SIG_SETMASK,old)
                yield Path(tmp)
            finally:
                signal.pthread_sigmask(signal.SIG_BLOCK,signals)
    finally:
        for sig,handler in saved.items():
            signal.signal(sig,handler)
        signal.pthread_sigmask(signal.SIG_SETMASK,old)


def sign_test(root, message, body):
    roots = []
    envelope = body
    with private_keys(root) as tmp:
        for i in range(2):
            key = Path(tmp)/str(i)
            public = root/f'reviewer{i}.pub'
            subprocess.run(['openssl','genpkey','-algorithm','ED25519','-out',key],check=True)
            subprocess.run(['openssl','pkey','-in',key,'-pubout','-out',public],check=True)
            envelope += subprocess.check_output(['openssl','pkeyutl','-sign','-rawin',
                                                 '-inkey',key,'-in',message])
            roots.append(public)
    (root/'approval.bin').write_bytes(envelope)
    return roots, envelope


def issue(root, artifacts, inputs, pid, booking, verifier):
    raw = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
    utc = time.time_ns()
    context = (Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
               digest(Path('/etc/machine-id').read_bytes()).hex(), os.urandom(32),
               utc, utc+CAP, utc, raw)
    def observe_now():
        return observe(artifacts, inputs, f'/proc/{pid}/exe', booking, 0, raw+CAP, pid)
    values, retained = observe_now()
    for name, data in retained.items():
        (root/(name+'.bin')).write_bytes(data)
    (root/'source.inventory').write_bytes(inventory_source())
    message = root/'projection.bin'
    body = payload(values, context)
    message.write_bytes(body)
    roots, envelope = sign_test(root, message, body)
    observed, rebuilt = observe_now()
    require(rebuilt == retained and observed == values, 'drift')
    now = (time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW), time.time_ns())
    spent = set()
    def gate(blob=envelope, ctx=context, keys=roots, stamp=now, used=None):
        return verify(blob, observed, ctx, keys, verifier, stamp,
                      set() if used is None else used, root)
    approved = gate(used=spent)
    reject(gate, envelope, context, roots, now, spent)
    for data in [envelope[:-1], envelope+b'x', envelope[:1]+envelope,
                 envelope[:-128]+bytes(64)+envelope[-64:], envelope[:-64]+bytes(64)]:
        reject(gate, data)
    reject(gate, envelope, context, roots[::-1])
    reject(gate, envelope, context, roots[:1]*2)
    reject(gate, envelope, ('other',)+context[1:])
    for stamp in [(raw-1,utc),(raw+CAP,utc+CAP),(raw+1,utc+CAP),(raw,utc+2_000_000)]:
        reject(gate, envelope, context, roots, stamp)
    fields = dict(values, approvals=approved)
    run = frame(fields)
    (root/'run.bin').write_bytes(run)
    pin = verify_run(run, observed, envelope)
    offset = 0
    for name in FIELDS:
        changed = bytearray(run)
        changed[offset] ^= 1
        reject(verify_run, changed, observed, envelope)
        print('rejected',name)
        offset += len(encode(name,fields[name]))
    require(offset == len(run), 'frame')
    print('13 envelope negatives, run',pin.hex())
    return pin


if __name__ == '__main__':
    make_run(*map(Path, sys.argv[1:]))
