"""Recover the prespecified ordinal size measure from C60 GNR-1."""
import json
import struct
import sys
from hashlib import sha256
from pathlib import Path

from provenance import require

PIN = '16e660072436ac93c0951ead78aaaba64aa7c878a416ceb50767789b3cc9c657'


def sizes(data):
    require(sha256(data).hexdigest() == PIN, 'size SHA')
    weights = struct.unpack('<221Q', data)
    require(sum(weights) == 4145710159, 'size total')
    return weights


def derive(root):
    with (root/'c60').open() as meta:
        orders = json.loads(next(meta))['block_orders']
    weights = [0]*221
    with (root/'c60.bin').open('rb') as stream:
        for block in range(-1, 24):
            order = orders[block+1]
            require(sorted(order) == list('CDGT'), 'order')
            for mode in order:
                for _ in range(8):
                    if mode != 'G':
                        stream.seek(93120, 1)
                    if mode == 'T':
                        calls = stream.read(7536*88)
                        stream.seek(576*352, 1)
                        if block < 0:
                            continue
                        seen = set()
                        for p,o,m,i,_,_,a,_,_,b,_ in struct.iter_unpack('<11Q', calls):
                            if (p,o,m) == (0,0,3):
                                require(i < 221 and i not in seen and b >= a, 'call')
                                seen.add(i)
                                weights[i] += b-a
                        require(len(seen) == 221, 'coverage')
    data = struct.pack('<221Q', *weights)
    sizes(data)
    return data


if __name__ == '__main__':
    Path(sys.argv[2]).write_bytes(derive(Path(sys.argv[1])))
