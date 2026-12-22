"""Independent process-group deadline for local, guarded portable fake runs."""
import argparse
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time


def _observe(pid):
    # This watchdog is the sole waiter. WNOWAIT pins even an exited leader.
    return os.waitid(os.P_PID,pid,os.WEXITED | os.WNOHANG | os.WNOWAIT)


def _stop(pid, sig):
    _observe(pid)  # ECHILD must stop us before any numeric group signal.
    if os.getsid(pid) != pid or os.getpgid(pid) != pid:
        raise RuntimeError('launcher is not the session and group leader')
    os.killpg(pid,sig)


def _members(pid):
    # Include zombies and descendants which changed group within this session.
    members = []
    for entry in os.listdir('/proc'):
        if not entry.isdecimal() or int(entry)==pid:
            continue
        other = int(entry)
        try:
            if os.getpgid(other)==pid or os.getsid(other)==pid:
                members.append(other)
        except ProcessLookupError:
            continue
    return members


def _pause(until):
    time.sleep(min(.05,max(0,until-time.monotonic())))


def _drain(pid, until):
    while True:
        exited = _observe(pid) is not None
        members = _members(pid)
        if exited and not members:
            return
        if time.monotonic() >= until:
            raise TimeoutError(f'leader_exited={exited} remaining={members}')
        _pause(until)


def _await_launcher(pid,deadline,grace):
    cutoff = deadline-2*grace
    while (status := _observe(pid)) is None:
        if time.monotonic() >= cutoff:
            raise TimeoutError('launcher deadline')
        _pause(cutoff)
    if status.si_code == os.CLD_EXITED and status.si_status == 0:
        _drain(pid,min(deadline-grace,time.monotonic()+grace))
        return True
    return False


def _watch(root, command, seconds):
    if not 0 < seconds <= 900:
        raise ValueError('outer deadline')
    deadline = time.monotonic()+seconds
    grace = min(5,seconds/4)
    root.mkdir()
    failure = None
    with TemporaryDirectory(dir=root.parent) as scratch:
        proc = subprocess.Popen(command,start_new_session=True,
                                env=dict(os.environ,C68B_KEY_SCRATCH=scratch))
        try:
            try:
                clean = _await_launcher(proc.pid,deadline,grace)
            except BaseException as exc:
                failure = repr(exc)
                clean = False
                # Give the whole group grace even if TERM ends the launcher.
                _stop(proc.pid,signal.SIGTERM)
                until = min(deadline-grace,time.monotonic()+grace)
                while time.monotonic() < until:
                    _pause(until)
            if not clean:
                _stop(proc.pid,signal.SIGKILL)
                _drain(proc.pid,deadline)
        except BaseException as cleanup:
            failure = f'{failure or ""} ESCALATE cleanup unconfirmed pgid={proc.pid} {cleanup!r}'
        # No code below this point may signal the group. Reap exactly once.
        try:
            code = proc.wait(timeout=max(0,deadline-time.monotonic()))
        except subprocess.TimeoutExpired:
            failure = f'{failure} ESCALATE launcher unreaped pid={proc.pid}'
        if failure:
            (root/'watchdog.failure').write_text('UNRESOLVED '+failure+'\n')
            code = 124
    if time.monotonic() >= deadline:
        code = 124
    with (root/'launcher.exit').open('xb') as out:
        out.write(f'{code}\n'.encode())
    if code:
        print('UNRESOLVED launcher',code,flush=True)
    return code


def run(root,build,path,pin,mode='full',seconds=600):
    command = [sys.executable,'-B',Path(__file__).with_name('portable.py'),
               '_child',root,build,path,pin,'--mode',mode]
    return _watch(root,command,seconds)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root',type=Path)
    parser.add_argument('build',type=Path)
    parser.add_argument('path',type=Path)
    parser.add_argument('pin')
    parser.add_argument('--mode',default='full')
    parser.add_argument('--seconds',type=float,default=600)
    sys.exit(run(**vars(parser.parse_args())))
