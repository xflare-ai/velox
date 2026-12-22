"""Closed successful-bundle inventory for the portable fake launcher."""
from provenance import digest, require

CLEAN = b'{"producer":0,"sink":0}\n'
FILES = frozenset("""
after.maps approval.bin before.maps builder.bin calls.bin cleanup.json draws.bin
end.bin expected.bin inputs.bin launcher.exit libraries.bin masters.bin orders.bin
out/builder.json out/completion.bin out/quiet.bin out/records.bin out/results.bin
out/samples.bin out/sink.bin out/sink.raw out/source.bin pids policy.bin
projection.bin reference.bin reference.json reviewer0.pub reviewer1.pub run.bin
source.inventory sql.bin stderr stdout target.json terminal.success topology.bin
""".split())


def terminal(root):
    return b'C68B/portable-success/v1\0'+b''.join(
        digest((root/name).read_bytes()) for name in ('target.json','end.bin','cleanup.json'))


def check_success(root):
    # Reject unknown paths too, including dangling links and future fault prefixes.
    paths = list(root.iterdir())
    require((root/'out').is_dir() and not (root/'out').is_symlink(),'UNRESOLVED out')
    paths.extend((root/'out').iterdir())
    require({p.relative_to(root).as_posix() for p in paths} == FILES|{'out'} and
            all(not p.is_symlink() and (p==root/'out' or p.is_file()) for p in paths),
            'UNRESOLVED inventory')
    require((root/'cleanup.json').read_bytes()==CLEAN, 'UNRESOLVED cleanup')
    require((root/'terminal.success').read_bytes()==terminal(root),'UNRESOLVED terminal')
    require((root/'launcher.exit').read_bytes()==b'0\n','UNRESOLVED launcher')
