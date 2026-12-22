"""Local synthetic Q3.1 only. Run this launcher under Stage A guard."""
from seal import *
import json,time,subprocess,platform,resource

def text(x):
    b=x.encode()
    return struct.pack('<I',len(b))+b
def vec(rows):
    return struct.pack('<I',len(rows))+b''.join(rows)
def inventory(paths):
    return vec([text(str(p))+Q(p.stat().st_size)+H(p.read_bytes()) for p in paths])
def put(path,data):
    with path.open('xb') as f:f.write(data)
    return H(data)
def run():
    binary,root,seal,src=map(Path,sys.argv[1:5])
    data=Path(os.environ['C68B_DATA']).resolve()
    root.mkdir()
    archive=data.parent
    reference=archive.parent/'quincy-sf1.413231dI/duck/03.1.json'
    ref=reference.read_bytes()
    v.need(H(ref).hex()=='80e76f1180aba4035cc4d8810a0c3d342ecbbc214583da7b617d9bb2c6d998e1')
    results=vec([vec([text("N" if x is None else "V"+x) for x in row]) for row in json.loads(ref)['rows']])
    put(root/'expected.bin',results)
    sql=(archive/'sql/3.sql').read_bytes()
    v.need(H(sql).hex()==json.loads(ref)['sql_sha256'])
    v.need(H((archive/'velox-sf1.sha256').read_bytes()).hex()=='492b7e3ef0a5cc76f840727bb6a211a5ca165769b35956975ab88ac4431710b4')
    subprocess.run(['sha256sum','-c','--quiet','velox-sf1.sha256'],cwd=archive,check=True)
    inputs=inventory([data/name/'part-00000.parquet' for name in ('item','date_dim','store_sales')]+
                     [archive/'velox-sf1.sha256',archive/'ds.jsonl'])
    libs=sorted(set(Path(x) for x in subprocess.check_output(['ldd',binary],text=True).split() if x.startswith('/')))
    sibling=Path('/sys/devices/system/cpu/cpu2/topology/thread_siblings_list').read_text().strip()
    micro=Path('/sys/devices/system/cpu/cpu2/microcode/version').read_text().strip()
    deadline=time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)+900_000_000_000
    manifest=(Q(3)+text(src.read_text().strip())+H(binary.read_bytes())+
              put(root/'libraries.bin',inventory(libs))+H(sql)+bytes.fromhex('b4097cf1e83ea5844b952a977423949a0f42738a87d912f9c5e4c88cca03dc3d')+
              put(root/'inputs.bin',inputs)+put(root/'reference.json',ref)+H(calls)+H(v.policy)+H(orders)+H((seal/'draws.bin').read_bytes())+
              put(root/'masters.bin',H(b'order')+H(b'select')+text('synthetic deterministic'))+
              put(root/'topology.bin',Q(2,0,0,3,1))+text(sibling)+text(micro)+text(platform.release())+
              text('CLOCK_MONOTONIC_RAW')+text('synthetic-unbooked')+bytes(32)+text(platform.node())+Q(0,deadline))
    runpin=put(root/'run.bin',manifest)
    out=root/'out'
    start=time.monotonic()
    proc=subprocess.run(['taskset','-c','2',binary],env=dict(os.environ,C68B_MODE='synthetic',C68B_SEAL=str(seal),
        C68B_RUN=str(root/'run.bin'),C68B_EXPECTED=str(root/'expected.bin'),C68B_OUT=str(out)))
    end=time.monotonic()
    n=(out/'source.bin').stat().st_size//56
    put(root/'end.bin',runpin+b''.join(H((out/(name+'.bin')).read_bytes()) for name in ('source','sink','completion','samples','quiet'))+
        Q(n)+V(range(n,1568))+Q(time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)>=deadline,int(proc.returncode==0)))
    print('seconds',end-start,'tasks',n,'children_peak_KiB',resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    proc.check_returncode()
if __name__=='__main__':run()
