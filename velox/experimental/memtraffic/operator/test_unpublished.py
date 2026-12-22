"""Reseal both task copies and inventories before testing fixture QA."""
import os
from pathlib import Path
from shutil import copytree
import sys
from tempfile import TemporaryDirectory

from provenance import digest, require
from seal import Q, V
from transport import receipt, vector
from verify_sf1 import acquisition_evidence, attest


def reseal(root, body, pin):
    out = root/'out'
    for name in ('records.bin', 'sink.raw'):
        (out/name).write_bytes(body)
    entry = receipt(0, body)
    stamp = (out/'sink.bin').read_bytes()[-8:]
    (out/'source.bin').write_bytes(vector([entry]))
    (out/'sink.bin').write_bytes(vector([entry+stamp]))
    hashes = b''.join(digest((out/(name+'.bin')).read_bytes())
                      for name in ('source','sink','completion','samples','quiet'))
    (root/'end.bin').write_bytes(pin+hashes+Q(1)+V(range(1,1568))+Q(0,1))


def exercise(root, build, fault):
    pin = attest(root, build)
    original = (root/'out/records.bin').read_bytes()
    reseal(root, original, pin)
    acquisition_evidence(root, pin, fault)
    changes = [(952,(0,0)), (20464,(4,)), (20504,(3,1))]
    if fault.endswith('overflow'):
        for i in range(4):
            slot = 66048+80*i
            for offset,value in ((0,1),(8,0),(16,0),(24,257),(32,0),(40,1),
                                 (48,0),(56,0),(64,2),(72,0)):
                changes.append((slot+offset,(value,)))
        changes.extend([(120,(1,)), (6112,(1,)), (6176,(1,)), (19720,(1,))])
    for pos, values in changes:
        body = bytearray(original)
        body[pos:pos+8*len(values)] = Q(*values)
        require(body != original, (fault,pos))
        reseal(root, body, pin)
        try:
            acquisition_evidence(root, pin, fault)
        except ValueError as exc:
            print(fault,pos,'rejected',exc)
        else:
            raise RuntimeError((fault,pos,'accepted contradiction'))


if __name__ == '__main__':
    cases, build = map(Path,sys.argv[1:])
    for fault in ('counter-overflow','active-overflow','callback'):
        with TemporaryDirectory(dir=os.environ['C68B_SCRATCH']) as tmp:
            exercise(copytree(cases/fault,Path(tmp)/fault),build,fault)
