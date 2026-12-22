"""Guarded integration tests. Only disposable copies are resealed."""
import json
from pathlib import Path
import shutil
import struct
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import portable
from provenance import HASHES, digest, frame
import replay
from seal import Q, V
from test_approval import sign_test
from transport import receipt
import verify_portable as check
import verify_sf1


def save_target(path,values):
    data = json.dumps(values,sort_keys=True).encode()
    path.write_bytes(data)
    return digest(data).hex()


def seal_end(root):
    end = root/'end.bin'
    parts = [(root/'out'/(k+'.bin')).read_bytes() for k in
             ('source','sink','completion','samples','quiet')]
    end.write_bytes(digest((root/'run.bin').read_bytes())+b''.join(map(digest,parts))+
                    Q(1568)+V([])+Q(0,1))
    (root/'terminal.success').write_bytes(portable.terminal(root))


def fixture(root):
    """Reseal a complete diagnostic copy, including each record's run binding."""
    shutil.copytree(base/'full',root,ignore=shutil.ignore_patterns('records.bin','sink.raw'))
    path = root/'target.json'
    values = json.loads(path.read_bytes())
    values.update(host='gnr2-fixture',smt='2,130',sibling=130,kernel='6.8.0-fixture',
                  microcode='0x210',booking='opaque fixture')
    pin = save_target(path,values)
    (base/'fixture.sha256').write_text(pin+'  sibling130/target.json\n')
    topo = portable.topology(values)
    (root/'topology.bin').write_bytes(topo)
    projection = root/'projection.bin'
    start, = struct.unpack_from('<Q',projection.read_bytes(),len(portable.DOMAIN)+32)
    fields = {k:digest((root/(k+'.bin')).read_bytes()) for k in HASHES
              if k not in ('binary','approvals')}
    fields.update(portable.fields(values),version=3,binary=bytes.fromhex(portable.FAKE),
                  deadlineRaw=start+values['duration_ns'])
    body = portable.projection(fields,pin,start)
    projection.write_bytes(body)
    _,envelope = sign_test(root,projection,body)
    run = frame(dict(fields,approvals=digest(envelope)))
    (root/'run.bin').write_bytes(run)
    out = root/'out'
    samples = bytearray((out/'samples.bin').read_bytes())
    for i in range(3136):
        offset = 36+107*i
        samples[offset:offset+40] = topo
    (out/'samples.bin').write_bytes(samples)
    src,dst = [bytearray((out/name).read_bytes()) for name in ('source.bin','sink.bin')]
    with (base/'full/out/records.bin').open('rb') as f, (out/'records.bin').open('xb') as a, \
            (out/'sink.raw').open('xb') as b:
        for i in range(1568):
            j,k = 4+56*i,4+64*i
            x = bytearray(f.read(replay.words(src,j+16,1)[0]))
            x[136:168] = digest(run)
            src[j:j+56] = dst[k:k+56] = receipt(i,x)
            a.write(x)
            b.write(x)
    (out/'source.bin').write_bytes(src)
    (out/'sink.bin').write_bytes(dst)
    seal_end(root)
    return pin


class Retained(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = base/'sibling130'
        cls.pin = fixture(cls.root)

    def test_off_host(self):
        with patch('portable.observed',side_effect=AssertionError), \
                patch('platform.node',side_effect=AssertionError), \
                patch('platform.release',side_effect=AssertionError):
            data = check.verify(self.root,verifier,self.pin)
        self.assertEqual(data,(base/'off.json').read_bytes())
        with self.assertRaises(ValueError):
            check.attest(self.root,verifier,self.pin,True)

    def test_legacy(self):
        run = digest((self.root/'run.bin').read_bytes())
        for supervised in (None,run):
            with self.assertRaises(ValueError):
                replay.verify(self.root,1568,{},supervised)
        with self.assertRaises(ValueError):
            verify_sf1.attest(self.root,verifier.parent)

    def test_target(self):
        path = self.root/'target.json'
        old = path.read_bytes()
        values = json.loads(old)
        with self.assertRaises(ValueError):
            check.attest(self.root,verifier,'0'*64)
        changes = dict(sibling=3,online=0,node=1,package=1,cpu=4,host='other',
                       kernel='other',microcode='other',booking='other',duration_ns=1,
                       smt='2-3',panel=1,clock='UTC')
        try:
            for k,x in changes.items():
                pin = save_target(path,{**values,k:x})
                with self.subTest(field=k), self.assertRaises(ValueError):
                    check.attest(self.root,verifier,pin)
            path.write_bytes((base/'target.json').read_bytes())
            with self.assertRaises(ValueError):
                check.attest(self.root,verifier,self.pin)
        finally:
            path.write_bytes(old)

    def test_run_deadline(self):
        path = self.root/'run.bin'
        old = path.read_bytes()
        try:
            path.write_bytes(old[:-8]+Q(replay.words(old,-8,1)[0]-1))
            with self.assertRaisesRegex(ValueError,'run binding'):
                check.attest(self.root,verifier,self.pin)
        finally:
            path.write_bytes(old)

    def test_mid_sample(self):
        path = self.root/'out/samples.bin'
        old = path.read_bytes()
        try:
            data = bytearray(old)
            struct.pack_into('<Q',data,4+1568*107+56,3)
            path.write_bytes(data)
            seal_end(self.root)
            with self.assertRaisesRegex(ValueError,'sample topology'):
                check.verify(self.root,verifier,self.pin)
        finally:
            path.write_bytes(old)
            seal_end(self.root)

    def test_sysfs(self):
        with TemporaryDirectory(dir=base) as d:
            cpu = Path(d)/'devices/system/cpu/cpu2'
            for sub in ('node0','topology','microcode','../cpu130'):
                (cpu/sub).mkdir(parents=True)
            (cpu/'topology/physical_package_id').write_text('0')
            (cpu/'topology/thread_siblings_list').write_text('2,130')
            (cpu/'microcode/version').write_text('0x210')
            (cpu/'../cpu130/online').write_text('1')
            self.assertEqual(portable.topology(portable.observed(Path(d))),Q(2,0,0,130,1))


class Aborts(unittest.TestCase):
    def test_prefix(self):
        for name,n,reason in [('mismatch',0,'observed host'),('expiry',0,'expired'),
                              ('cell',8,'cell boundary'),('partial',1,'transport partial')]:
            root = base/name
            report = json.loads((root/'abort.json').read_bytes())
            self.assertEqual((report['completed'],report['admitted'],report['reason'],
                              report['status']),(n,n,reason,'UNRESOLVED'))
            self.assertEqual((root/'unused.bin').read_bytes(),V(range(n,1568)))
            self.assertEqual(len((root/'samples.prefix').read_bytes()),4+214*n)
            if name=='mismatch':
                self.assertFalse((root/'pids').exists())
                continue
            cleanup = json.loads((root/'cleanup.json').read_bytes())
            self.assertTrue(all(type(x) is int for x in cleanup.values()))
            self.assertTrue(all(not Path('/proc',p).exists() for p in
                                (root/'pids').read_text().split()[1:]))
            if name=='expiry':
                self.assertFalse((root/'out/records.bin').exists())
                continue
            pin = digest((root/'target.json').read_bytes()).hex()
            run,_,_ = check.attest(root,verifier,pin,True)
            if name=='partial':
                verify_sf1.transfer_evidence(root,run,name)
                continue
            out = root/'out'
            data = (out/'records.bin').read_bytes()
            self.assertEqual(data,(out/'sink.raw').read_bytes())
            sink = replay.table((out/'sink.bin').read_bytes(),64,n)
            done = replay.table((root/'completion.prefix').read_bytes(),300,n)
            pos = 0
            seen = set()
            for i in range(n):
                length, = replay.words(sink,64*i+16,1)
                x = data[pos:pos+length]
                pos += length
                self.assertEqual(receipt(i,x),sink[64*i:64*i+56])
                replay.teardown(x,bytes(done[300*i:300*(i+1)])+Q(0))
                row = replay.record(x,i,seen,run,x[384:448])
                self.assertEqual(row['status'],replay.v.OK)
            self.assertEqual(pos,len(data))


if __name__ == '__main__':
    base,verifier = map(Path,sys.argv[1:3])
    del sys.argv[1:3]
    unittest.main()
