"""Re-use frozen release command lines, redirect every output."""
import sys,json,shlex,subprocess,concurrent.futures
from pathlib import Path
B=Path.cwd()
src=Path(__file__).resolve().parent
out=Path(sys.argv[1]).resolve()
out.mkdir(exist_ok=True)
commands=json.loads((B/'compile_commands.json').read_bytes())
link=shlex.split((out.parent/'link.txt').read_text())[2:-2]
def run(cmd):
    print(shlex.join(cmd),flush=True)
    subprocess.run(cmd,check=True)
def compile(name):
    pattern='/exec/'+name+'.cpp' if name in ('Driver','Task') else '/memtraffic/tests/'+name+'.cpp'
    if name=='Query': pattern='/memtraffic/tests/MemoryTrafficTpcdsTest.cpp'
    x,=[x for x in commands if x['file'].endswith(pattern)]
    cmd=shlex.split(x['command'])
    cmd[cmd.index('-o')+1]=str(out/(name+'.cpp.o'))
    if name=='Query': cmd[-1]=str(src/'Query.cpp')
    run(cmd)
def build(names):
    with concurrent.futures.ThreadPoolExecutor(4) as ex: list(ex.map(compile,names))
def binary(name,extra=None):
    cmd=[]
    for arg in link:
        if arg.startswith('-Wl,--dependency-file'):continue
        if arg.endswith('.cpp.o'):
            path=Path(arg)
            if extra and path.name not in ('Main.cpp.o','TpcdsPlans.cpp.o'):continue
            if (out/path.name).exists(): arg=str(out/path.name)
        cmd.append(arg)
    if extra: cmd[cmd.index('-o'):cmd.index('-o')]=extra
    cmd[cmd.index('-o')+1]=str(out/name)
    run(cmd)
if sys.argv[2]=='default':
    build(['Driver','Task','Main','MemoryTrafficTpcdsTest','RdpmcTest','TpcdsPlans','SelectiveTrafficListenerTest'])
    binary('default')
elif sys.argv[2]=='query':
    build(['Query','Main','TpcdsPlans'])
else:
    common=str(out/"Common.o")
    run(["g++","-O3","-std=c++20","-c",str(src/"Common.cpp"),"-o",common])
    for mode in sys.argv[3:] or ['fake','live']:
        obj=str(out/(mode+'.o'))
        run(['g++','-O3','-std=c++20','-Wall','-Wextra','-fno-omit-frame-pointer',
             '-DC68B_LIVE='+str(int(mode=='live')),'-c',str(src/'Panel.cpp'),'-o',obj])
        binary(mode,['-Wl,-Map='+str(out/(mode+'.map')),common,obj,str(out/'Query.cpp.o')])
