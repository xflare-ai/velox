"""Canonical run.bin. Trust policy is supplied separately, never from the frame."""
from hashlib import sha256
from pathlib import Path
import os
import platform
import struct
import time


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(data):
    return sha256(data).digest()


def word(value):
    require(type(value) is int and 0 <= value < 2**64, 'word')
    return struct.pack('<Q', value)


def text(value):
    require(type(value) is str and value and '\0' not in value, 'text')
    data = value.encode('utf-8')
    return struct.pack('<I', len(data)) + data


def inventory(paths):
    items = sorted(set(Path(p).resolve(strict=True) for p in paths))
    require(items, 'empty inventory')
    out = bytearray(struct.pack('<I', len(items)))
    for path in items:
        data = path.read_bytes()
        out += text(str(path)) + word(len(data)) + digest(data)
    return bytes(out)


def topology(cpu=2):
    cpu_dir = Path('/sys/devices/system/cpu')
    base = cpu_dir / f'cpu{cpu}'
    def read(name):
        return (base/name).read_text().strip()
    node, = base.glob('node[0-9]*')
    siblings = read('topology/thread_siblings_list')
    cpus = set()
    for chunk in siblings.split(','):
        ends = chunk.split('-')
        cpus.update(range(int(ends[0]), int(ends[-1])+1))
    other, = cpus - {cpu}
    online = int((cpu_dir/f'cpu{other}/online').read_text()) if other else 1
    return (cpu, int(node.name[4:]), int(read('topology/physical_package_id')),
            other, online), siblings, read('microcode/version')


def loaded_libraries(pid):
    libs = set()
    for line in Path(f'/proc/{pid}/maps').read_text().splitlines():
        fields = line.split(maxsplit=5)
        if len(fields) == 6 and 'x' in fields[1] and fields[5].startswith('/'):
            path = Path(fields[5])
            stat = path.stat()
            require(stat.st_ino == int(fields[4]) and
                    (os.major(stat.st_dev), os.minor(stat.st_dev)) ==
                    tuple(int(x, 16) for x in fields[3].split(':')), 'mapped identity')
            libs.add(path)
    return libs


def observe(artifacts, inputs, binary, booking, panel, deadline, pid='self'):
    topo, smt, microcode = topology()
    libs = loaded_libraries(pid)
    retained = dict(artifacts)
    retained.update(libraries=inventory(libs), inputs=inventory(inputs),
                    topology=b''.join(map(word, topo)))
    require(set(retained) == set(HASHES)-{'binary','approvals'}, 'inventory')
    time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
    values = {name:digest(data) for name,data in retained.items()}
    values.update(version=3, source=digest(inventory_source()).hex(),
                  binary=digest(Path(binary).read_bytes()), smt=smt,
                  microcode=microcode, kernel=platform.release(),
                  clock='CLOCK_MONOTONIC_RAW', booking=booking,
                  host=platform.node(), panel=panel, deadlineRaw=deadline)
    return values, retained


def inventory_source():
    here = Path(__file__).resolve().parent
    return inventory(p for p in here.iterdir() if p.suffix in ('.cpp','.h','.py'))


FIELDS = ('version source binary libraries sql builder inputs reference calls policy '
          'orders draws masters topology smt microcode kernel clock booking approvals '
          'host panel deadlineRaw').split()
HASHES = FIELDS[2:14] + ['approvals']


def encode(name, value):
    if name in HASHES:
        require(type(value) is bytes and len(value) == 32, name)
        return value
    return word(value) if name in ('version','panel','deadlineRaw') else text(value)


def frame(values, projection=False):
    fields = [k for k in FIELDS if not projection or k != 'approvals']
    require(set(values) == set(fields) and values['version'] == 3, 'schema')
    return b''.join(encode(k, values[k]) for k in fields)


def verify_run(raw, observed, envelope):
    expected = frame(dict(observed, approvals=digest(envelope)))
    require(raw == expected, 'run binding')
    return digest(raw)
