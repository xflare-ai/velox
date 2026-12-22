"""Guarded Linux watchdog ordering tests. Signal only freshly created sessions."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import unittest
from unittest.mock import patch

import portable_watchdog as watchdog


CHILD = """
import os, signal, sys, time
from pathlib import Path
root, mode = Path(sys.argv[1]), sys.argv[2]
(root/'leader').write_text(str(os.getpid()))
if mode == 'nonzero':
    sys.exit(7)
if mode == 'stall':
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if mode in ('descendant','unconfirmed') and os.fork()==0:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    (root/'descendant').write_text(str(os.getpid()))
time.sleep(15)
"""


class Watchdog(unittest.TestCase):
    def exercise(self,mode):
        root = base/mode
        events = []
        killpg,wait,members = os.killpg,subprocess.Popen.wait,watchdog._members
        survivor = root/'descendant'

        def send(group,sig):
            # Independently confirm a waitable direct child before forwarding.
            status = os.waitid(os.P_PID,group,os.WEXITED|os.WNOWAIT|os.WNOHANG)
            self.assertEqual(group,int((root/'leader').read_text()))
            self.assertEqual((os.getpgid(group),os.getsid(group)),(group,group))
            self.assertNotIn('wait',events)
            events.append(sig.name)
            if sig==signal.SIGKILL:
                if mode in ('term','descendant','unconfirmed'):
                    self.assertEqual(status.si_status,signal.SIGTERM)
                if mode=='stall':
                    self.assertIsNone(status)
                if mode in ('descendant','unconfirmed'):
                    self.assertIn(int(survivor.read_text()),members(group))
            killpg(group,sig)

        def scan(pid):
            actual = members(pid)
            if mode=='unconfirmed':
                # Simulate a stale positive observation after a real group KILL.
                return [int(survivor.read_text())]
            if not actual and watchdog._observe(pid) is not None:
                events.append('empty')
            return actual

        def reap(proc,*args,**kwargs):
            events.append('wait')
            return wait(proc,*args,**kwargs)

        command = [sys.executable,'-c',CHILD,root,mode]
        start = time.monotonic()
        with patch('os.killpg',side_effect=send), \
                patch.object(subprocess.Popen,'wait',reap), \
                patch.object(watchdog,'_members',side_effect=scan):
            code = watchdog._watch(root,command,2)
        self.assertLess(time.monotonic()-start,5)
        expected = [] if mode=='nonzero' else ['SIGTERM']
        expected.append('SIGKILL')
        if mode!='unconfirmed':
            expected.append('empty')
        self.assertEqual(events,expected+['wait'])
        self.assertEqual(code,7 if mode=='nonzero' else 124)
        self.assertEqual((root/'launcher.exit').read_text(),f'{code}\n')
        self.assertFalse(Path('/proc',(root/'leader').read_text()).exists())
        if survivor.exists():
            self.assertFalse(Path('/proc',survivor.read_text()).exists())
        if mode!='nonzero':
            report = (root/'watchdog.failure').read_text()
            self.assertIn('UNRESOLVED',report)
            self.assertEqual('ESCALATE cleanup unconfirmed' in report,mode=='unconfirmed')
            if mode=='unconfirmed':
                self.assertIn(survivor.read_text(),report)
        print(mode,events,flush=True)

    def test_nonzero(self):
        self.exercise('nonzero')

    def test_term_exit(self):
        self.exercise('term')

    def test_kill(self):
        self.exercise('stall')

    def test_orphan(self):
        self.exercise('descendant')

    def test_escalation(self):
        self.exercise('unconfirmed')

    def test_no_signal_without_owned_leader(self):
        for sid,pgid in ((100002,100001),(100001,100002)):
            with patch.object(watchdog,'_observe'), patch('os.getsid',return_value=sid), \
                    patch('os.getpgid',return_value=pgid), patch('os.killpg') as send:
                with self.assertRaises(RuntimeError):
                    watchdog._stop(100001,signal.SIGKILL)
                send.assert_not_called()
        with patch('os.waitid',side_effect=ChildProcessError), patch('os.killpg') as send:
            with self.assertRaises(ChildProcessError):
                watchdog._stop(100001,signal.SIGKILL)
            send.assert_not_called()


if __name__=='__main__':
    base = Path(sys.argv.pop(1))
    base.mkdir()
    unittest.main()
