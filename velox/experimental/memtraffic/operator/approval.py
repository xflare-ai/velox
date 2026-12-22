"""Synthetic reviewer protocol. Never authorizes the live ELF."""
from provenance import frame, require, word, text, digest
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess

DOMAIN = b'C68B/synthetic-root/v1\0'
CAP = 900_000_000_000


def payload(values, context):
    boot, machine, nonce, start, end, utc, raw = context
    require(values['booking'].startswith('synthetic-') and len(nonce) == 32, 'domain')
    return (DOMAIN + frame(values, projection=True) + text(boot) + text(machine)
            + nonce + word(start) + word(end) + word(utc) + word(raw))


def verify(envelope, values, context, roots, verifier, now, spent, scratch):
    expected = payload(values, context)
    require(len(envelope) == len(expected)+128 and envelope[:-128] == expected, 'projection')
    _, _, nonce, start, end, utc, raw = context
    current, wall = now
    limit = values['deadlineRaw']
    require(raw <= current < limit <= raw+CAP and start <= utc <= wall < end
            and utc+limit-raw <= end and abs((wall-utc)-(current-raw)) <= 1_000_000,
            'clock')
    require(nonce not in spent and len(roots) == 2, 'replay')
    public = [subprocess.check_output(['openssl','pkey','-pubin','-in',key,
                                       '-outform','DER']) for key in roots]
    require(public[0] != public[1], 'independent keys')
    with TemporaryDirectory(dir=scratch) as tmp:
        message = Path(tmp)/'signed'
        for key, sig in zip(roots, (envelope[-128:-64], envelope[-64:])):
            message.write_bytes(sig+expected)
            require(subprocess.run([verifier,key,message]).returncode == 0, 'signature')
    spent.add(nonce)
    return digest(envelope)
