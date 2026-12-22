"""Verify retained portable fake evidence without resolving producer paths."""
import argparse
import json
from pathlib import Path
import struct
import subprocess

import portable
from terminal_evidence import check_success
from portable import DOMAIN, FAKE, NOTICE, fields, projection, signatures, topology
from provenance import HASHES, digest, require, text, verify_run
import replay
from seal import Q, calls, orders, v
from sf1_identity import BUILDER

INPUTS = {
    'date_dim/part-00000.parquet':'c4979cea2bb0da8fcdb80cfc1dc767a6053dabe1b5a86f8495875e965009351c',
    'item/part-00000.parquet':'d85d22763ee74f5477fc3d36561a96749d61f714fb1562653ec061c56ecc349b',
    'store_sales/part-00000.parquet':'b287e4ff83589075fcedbfa93ca9b6a1338b660691e02cad112656cb15d9f6f7',
    'ds.jsonl':'ccf4bc1ea4c011a855080960265102c48069738fd7318f076a9b46991b724e5c',
    'velox-sf1.sha256':'492b7e3ef0a5cc76f840727bb6a211a5ca165769b35956975ab88ac4431710b4',
}
DRAWS = 'a31ec7db3676860b7a1703e9b56acfac1353af8adaf7d36b297403042e04ce2e'


def inventory(data):
    count, = struct.unpack_from('<I',data)
    pos = 4
    entries = {}
    for _ in range(count):
        n, = struct.unpack_from('<I',data,pos)
        pos += 4
        name = data[pos:pos+n].decode()
        pos += n
        size,h = struct.unpack_from('<Q32s',data,pos)
        require(name.startswith('/') and name not in entries and size, 'inventory item')
        entries[name] = h.hex()
        pos += 40
    require(entries and pos==len(data) and list(entries)==sorted(entries,key=Path),
            'inventory framing')
    return entries


def attest(root,verifier,pin,on_host=False):
    def read(name):
        return (root/name).read_bytes()
    target = portable.Target(root,pin,False)
    if on_host:
        target.check()
    expected = target.values
    start, = struct.unpack_from('<Q',read('projection.bin'),len(DOMAIN)+32)
    deadline = start+expected['duration_ns']
    require(0 < start < deadline < 2**64,'window')
    values = {k:digest(read(k+'.bin')) for k in HASHES if k not in ('binary','approvals')}
    values.update(fields(expected),version=3,binary=bytes.fromhex(FAKE),deadlineRaw=deadline)
    require(read('topology.bin')==topology(expected),'topology')
    require(digest(read('source.inventory')).hex()==values['source'],'source')
    inventory(read('source.inventory'))
    require(read('builder.bin')==read('out/builder.json') and values['builder'].hex()==BUILDER,
            'builder')
    require(read('reference.bin')==read('reference.json') and
            values['sql'].hex()==json.loads(read('reference.json'))['sql_sha256'],'reference')
    require(read('calls.bin')==calls and read('policy.bin')==v.policy and
            read('orders.bin')==orders and values['draws'].hex()==DRAWS and
            read('masters.bin')==digest(b'order')+digest(b'select')+text('synthetic deterministic'),
            'seal')
    inputs = inventory(read('inputs.bin'))
    require(len(inputs)==len(INPUTS) and
            all(any(path.endswith('/'+name) and h==want for path,h in inputs.items())
                for name,want in INPUTS.items()), 'inputs')
    libraries = inventory(read('libraries.bin'))
    require(FAKE in libraries.values(), 'mapped fake')
    for name in ('before.maps','after.maps'):
        paths = {z[5] for line in read(name).decode().splitlines()
                 if len(z:=line.split(maxsplit=5))==6 and 'x' in z[1] and z[5].startswith('/')}
        require(paths==libraries.keys(),'mapped libraries')
    envelope = signatures(root,verifier,projection(values,pin,start))
    run = verify_run(read('run.bin'),values,envelope)
    return run,struct.unpack('<5Q',topology(expected)),start


def verify(root,verifier,pin,on_host=False):
    check_success(root)
    run,topo,start = attest(root,verifier,pin,on_host)
    out = root/'out'
    require(replay.words((out/'quiet.bin').read_bytes(),36,1)[0]>=start,'before window')
    samples = replay.table((out/'samples.bin').read_bytes(),107,3136)
    for i in range(3136):
        require(replay.words(samples,107*i+32,5)==topo,'sample topology')
    subprocess.run(['cmp',out/'records.bin',out/'sink.raw'],check=True)
    rows = {}
    status = replay._verify_records(root,1568,rows,run,topo)
    require(status==v.OK and len(rows)==1568,'panel')
    data = v.export(rows,status)
    check_success(root)
    return data


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root',type=Path)
    parser.add_argument('verifier',type=Path)
    parser.add_argument('pin')
    parser.add_argument('export',type=Path)
    parser.add_argument('--on-host',action='store_true')
    args = parser.parse_args()
    try:
        data = verify(args.root,args.verifier,args.pin,args.on_host)
    except Exception:
        print(NOTICE,'UNRESOLVED')
        raise
    args.export.write_bytes(data)
    print(NOTICE,v.OK,1568,digest(data).hex())
