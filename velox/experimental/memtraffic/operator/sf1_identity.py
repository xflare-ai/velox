"""Synthetic SF1 authorization bound to the waiting C++ process."""
import json
import os
from pathlib import Path
import subprocess
from provenance import digest, inventory, loaded_libraries, require, text
from seal import calls, orders, v
from test_approval import issue
from transport import vector

BUILDER = 'b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d'


def workload(root):
    data = Path(os.environ['C68B_DATA']).resolve()
    archive = data.parent
    reference = (archive.parent/'quincy-sf1.413231dI/duck/03.1.json').read_bytes()
    require(digest(reference).hex() ==
            '80e76f1180aba4035cc4d8810a0c3d342ecbbc214583da7b617d9bb2c6d998e1', 'reference')
    manifest = archive/'velox-sf1.sha256'
    require(digest(manifest.read_bytes()).hex() ==
            '492b7e3ef0a5cc76f840727bb6a211a5ca165769b35956975ab88ac4431710b4', 'data')
    subprocess.run(['sha256sum','-c','--quiet',manifest.name], cwd=archive, check=True)
    sql = (archive/'sql/3.sql').read_bytes()
    ref = json.loads(reference)
    require(digest(sql).hex() == ref['sql_sha256'], 'SQL')
    (root/'reference.json').write_bytes(reference)
    results = vector([vector([text('N' if x is None else 'V'+x) for x in row])
                      for row in ref['rows']])
    (root/'expected.bin').write_bytes(results)
    inputs = [data/table/'part-00000.parquet' for table in ('item','date_dim','store_sales')]
    return sql, reference, inputs+[manifest,archive/'ds.jsonl']


def bind(root, pid, binary, verifier, workload_bytes):
    return _bind(root, pid, binary, verifier, workload_bytes, issue)


def _bind(root, pid, binary, verifier, workload_bytes, issuer):
    sql, reference, inputs = workload_bytes
    require(Path(f'/proc/{pid}/exe').samefile(binary), 'producer executable')
    plan = (root/'out/builder.json').read_bytes()
    require(digest(plan).hex() == BUILDER, 'plan fingerprint')
    seal = Path(os.environ['C68B_SEAL'])
    require((seal/'orders.bin').read_bytes() == orders, 'order seal')
    artifacts = dict(sql=sql, reference=reference, builder=plan, calls=calls,
                     policy=v.policy, orders=orders, draws=(seal/'draws.bin').read_bytes(),
                     masters=digest(b'order')+digest(b'select')+text('synthetic deterministic'))
    (root/'before.maps').write_bytes(Path(f'/proc/{pid}/maps').read_bytes())
    return issuer(root, artifacts, inputs, pid, 'synthetic-unbooked-sf1', verifier)


def confirm(root, pid):
    (root/'after.maps').write_bytes(Path(f'/proc/{pid}/maps').read_bytes())
    require(inventory(loaded_libraries(pid)) == (root/'libraries.bin').read_bytes(),
            'mapped libraries changed')
