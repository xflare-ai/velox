"""Run under the guard against a disposable, complete portable rehearsal."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import portable_watchdog
from provenance import digest
import replay
from seal import Q, V
import terminal_evidence
from test_approval import sign_test
import verify_portable


class Terminal(unittest.TestCase):
    def reject(self,root,reason):
        for live in (False,True):
            with self.subTest(reason=reason,on_host=live):
                with self.assertRaisesRegex(ValueError,'UNRESOLVED'):
                    verify_portable.verify(root,build/'verify-test',pin,live)
                print('UNRESOLVED',reason,'on-host' if live else 'off-host')

    def test_mutations(self):
        root = base/'copied'
        terminal_evidence.check_success(root)
        for name in ('ABORT','abort.json','completion.prefix','samples.prefix',
                     'quiet.prefix','unused.bin','out/ack-prefix.bin','watchdog.failure',
                     'out/future.prefix'):
            (root/name).touch(exist_ok=False)
            try:
                self.reject(root,name)
            finally:
                (root/name).unlink()
        files = ('cleanup.json','terminal.success','launcher.exit')
        original = {name:(root/name).read_bytes() for name in files}
        def mutate(reason,updates):
            try:
                for name,data in updates.items():
                    if data is None:
                        (root/name).unlink()
                    else:
                        (root/name).write_bytes(data)
                self.reject(root,reason)
            finally:
                for name,data in original.items():
                    (root/name).write_bytes(data)
        for i,name in enumerate(files):
            mutate('missing '+name,{name:None})
            if i<2:
                mutate('loss before '+name,{k:None for k in files[i:]})
        for data in (b'{',b'{}\n',b'{"producer":0}\n',b'{"sink":0}\n',
                     b'{"producer":0,"sink":0,"extra":0}\n',b'{"sink":0,"producer":0}\n',
                     terminal_evidence.CLEAN.rstrip(),terminal_evidence.CLEAN+b' '):
            mutate(repr(data),{'cleanup.json':data})
        for field in ('producer','sink'):
            for value in (1,-9,True,False,'0',0.0,None):
                exits = dict(producer=0,sink=0)
                exits[field] = value
                data = json.dumps(exits,separators=(',',':')).encode()+b'\n'
                mutate(f'{field} {value!r}',{'cleanup.json':data})
        mutate('bad terminal',{'terminal.success':b'success'})
        mutate('failed launcher',{'launcher.exit':b'1\n'})
        mutate('malformed launcher',{'launcher.exit':b'00\n'})
        terminal_evidence.check_success(root)

    def test_keys(self):
        for interrupted in (False,True):
            with TemporaryDirectory(dir=base) as parent:
                root = Path(parent)/'run'
                root.mkdir()
                msg = root/'message'
                msg.write_bytes(b'private scratch diagnostic')
                observed = []
                real = subprocess.run
                def inspect(cmd,*args,**kwargs):
                    result = real(cmd,*args,**kwargs)
                    if cmd[1]=='genpkey':
                        key = Path(cmd[-1])
                        observed.append(key)
                        self.assertTrue(key.is_file())
                        self.assertEqual(key.parent.stat().st_mode & 0o777,0o700)
                        self.assertFalse(key.resolve().is_relative_to(root.resolve()))
                        self.assertFalse(any(b'PRIVATE KEY' in p.read_bytes()
                                             for p in root.rglob('*') if p.is_file()))
                        if interrupted:
                            os.kill(os.getpid(),signal.SIGTERM)
                    return result
                with patch('subprocess.run',inspect):
                    if interrupted:
                        with self.assertRaises(InterruptedError):
                            sign_test(root,msg,msg.read_bytes())
                    else:
                        sign_test(root,msg,msg.read_bytes())
                self.assertEqual(len(observed),1 if interrupted else 2)
                self.assertFalse(any(p.parent.exists() for p in observed))
                self.assertFalse(any(b'PRIVATE KEY' in p.read_bytes()
                                     for p in root.rglob('*') if p.is_file()))

    def test_cooperative(self):
        root = base/'cooperative'
        command = [sys.executable,'-B',str(Path(portable_watchdog.__file__)),root,
                   build,base/'target.json',pin,'--seconds','45']
        with (base/'cooperative.log').open('xb') as log:
            with subprocess.Popen(command,stdout=log,stderr=log) as outer:
                deadline = time.monotonic()+35
                records = root/'out/records.bin'
                # Eight flushed records precede the post-cell quiet window.
                while not records.exists() or records.stat().st_size < 8*1235712:
                    self.assertIsNone(outer.poll())
                    self.assertLess(time.monotonic(),deadline)
                    time.sleep(.005)
                (root/'ABORT').touch(exist_ok=False)
                self.assertNotEqual(outer.wait(timeout=15),0)
        report = json.loads((root/'abort.json').read_bytes())
        self.assertEqual((report['status'],report['reason']),('UNRESOLVED','operator abort'))
        n = report['completed']
        admitted = report['admitted']
        self.assertGreater(n,0)
        self.assertIn(admitted,(n,n+1))
        self.assertEqual((root/'unused.bin').read_bytes(),V(range(admitted,1568)))
        self.assertEqual(len((root/'completion.prefix').read_bytes()),4+300*n)
        self.assertEqual(len((root/'samples.prefix').read_bytes()),4+107*(n+admitted))
        self.assertGreaterEqual(records.stat().st_size,n*1235712)
        source = records.read_bytes()
        sink = (root/'out/sink.raw').read_bytes()
        self.assertEqual(sink,source[:len(sink)])
        self.assertGreaterEqual(len(sink),n*1235712)
        done = replay.table((root/'completion.prefix').read_bytes(),300,n)
        results = (root/'expected.bin').read_bytes()
        reference = json.loads((root/'reference.json').read_bytes())
        rows = [len(row).to_bytes(4,'little')+b''.join(
            replay.text('N' if x is None else 'V'+x) for x in row)
                for row in reference['rows']]
        self.assertEqual(results,results[:4]+b''.join(rows))
        expected = digest(results)+digest(results[:4]+b''.join(sorted(rows)))
        run = digest((root/'run.bin').read_bytes())
        seen = set()
        for t in range(n):
            record = source[t*1235712:(t+1)*1235712]
            replay.teardown(record,bytes(done[300*t:300*(t+1)])+Q(0))
            row = replay.record(record,t,seen,run,expected)
            self.assertEqual(row['status'],replay.v.OK)
        self.assertFalse((root/'terminal.success').exists())
        self.assertNotEqual((root/'launcher.exit').read_bytes(),b'0\n')
        exits = json.loads((root/'cleanup.json').read_bytes())
        self.assertEqual(set(exits),{'producer','sink'})
        self.assertTrue(all(type(v) is int for v in exits.values()))
        for pid in (root/'pids').read_text().split():
            self.assertFalse(Path('/proc',pid).exists())
        self.reject(root,'cooperative abort')

    def test_watchdog(self):
        for phase,stall in (('setup','time.sleep(60)'),
                            ('io','r,w=os.pipe(); os.read(r,1)')):
            root = base/phase
            script = ('import signal,time,os,pathlib,sys;'
                      'signal.signal(signal.SIGTERM,signal.SIG_IGN);'
                      'p=pathlib.Path(sys.argv[1]);'
                      '(p/"progress").write_text(str(os.getpid()));'+stall)
            then = time.monotonic()
            code = portable_watchdog._watch(root,[sys.executable,'-c',script,root],2)
            self.assertLess(time.monotonic()-then,8)
            self.assertEqual(code,124)
            self.assertFalse((root/'pids').exists())
            self.assertFalse(Path('/proc',(root/'progress').read_text()).exists())
            self.assertIn('UNRESOLVED',(root/'watchdog.failure').read_text())
            self.assertEqual((root/'launcher.exit').read_bytes(),b'124\n')
            self.reject(root,phase)


if __name__ == '__main__':
    base,build = map(Path,sys.argv[1:3])
    pin = digest((base/'target.json').read_bytes()).hex()
    del sys.argv[1:3]
    unittest.main()
