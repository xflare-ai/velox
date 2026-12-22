"""Strict offline QA for task excerpts. Never authorize a panel from an excerpt."""
import replay as r
from provenance import require
from seal import H, Q, V, v
from transport import U, receipt, vector
from verify_sf1 import strict_acquisition

# Task 8 layouts from ENCODING 94–105 and the supplement's exact query states.
# stage, direct count, rows, snaps, committed rows, pairs, slot, reason
SCRIPT = {
    'pre-audit': (6,2,0,0,0,0,0,64),
    'post-audit': (14,5,7536,892,7536,446,0,64),
    'exhaustion': (9,3,1,1,0,0,0,64),
    'failed-exit': (11,3,1,2,0,0,0,64),
    'left-selected': (11,3,1,2,1,1,U,4),
    'exit-clock': (11,3,1,2,0,1,U,4),
    'ready-check': (9,3,1,1,0,0,U,2),
}


def scripted(x, name):
    stage,nd,n,ns,committed,pairs,slot,reason = SCRIPT[name]
    published = name == 'post-audit'
    token = (9<<32)+1 if nd == 3 else U
    require(r.words(x,96,5)==(n,ns,committed,pairs,2),'attempts')
    require(r.words(x,20456,9)==(stage,0,nd,n,ns,token,slot,8 if slot==0 else U,reason),
            'failure')
    require(x[136:168]==H(b'fixture-run') and x[232:264]==H(b'fixture-draw'),'markers')
    require(x[376:448]==(Q(38)+H(b'fixture-result')*2 if published else bytes(72)),'results')
    require(r.words(x,448,17)==(201000000, U if nd==2 else 90,151000 if published else U,
            151001 if published else U,152000,500,600,700,800,0,0,0,0,101,16,17,0),'profile')
    require(r.words(x,904,10)==(42,43,44,45,15,15,1,1,15,15),'group')
    if reason == 4:
        require(r.words(x,65600,6)==(100,104,105,109,110,U),'late clock row')
        require(r.words(x,66016,4)==(110,111,112,U if name=='exit-clock' else 113),
                'late clock service')
    if name == 'ready-check':
        require(r.words(x,65664,4)==(100,U,U,103),'skipped service')
    require(r.validate_stop(x,range(9,1568),strict=True)==v.U,'scripted stop')


def task(x, name, pin, results):
    if name in SCRIPT:
        scripted(x,name)
    elif name in ('success','drop','partial'):
        require(r.record(x,0,set(),pin,results)['status']==v.OK,'complete record')
    else:
        strict_acquisition(x,pin,name)
    # Resource deltas are observed, with U reserved for absence.
    require(U not in r.words(x,520,4),'resource deltas')


def end_frame(pin, frames, attempted):
    return (pin+b''.join(H(frames[k]) for k in ('source','sink','completion','samples','quiet'))
            +Q(attempted)+V(range(attempted,1568))+Q(0,1))


def envelope(frames, name, pin, owner):
    """One-task QA, including a scoped task-8 wrapper for standalone goldens."""
    x = frames['body']
    t = 8 if name in SCRIPT else 0
    drop = name in ('drop','partial')
    full = name == 'success'
    require(frames['end']==end_frame(pin,frames,1568 if full else t+1),'end')
    if full:
        # Inspect the first task in its original full-panel framing.
        frames = frames.copy()
        for key,size,n,m in [('source',56,1568,1),('sink',64,1568,1),
                             ('completion',308,1568,1),('samples',107,3136,2),
                             ('quiet',48,392,1)]:
            data = r.table(frames[key],size,n)
            frames[key] = vector([bytes(data[i*size:(i+1)*size]) for i in range(m)])
    require(frames['copy']==(x[:len(x)//2] if name=='partial' else x),'retained sink')
    entry = receipt(t,x)
    require(frames['source']==vector([entry]),'source')
    done = frames['completion']
    require(done==vector([done[4:]]) and len(done)>=120,'completion count')
    item = done[4:]
    task_id,g,stage,error,recv,release,te,pe,end = r.words(item,0,9)
    require((task_id,g,stage,error)==(t,t+1,20 if drop else 0,0),'completion identity')
    require(item[-8:]==Q(int(name!='success')),'terminal status')
    r.teardown(x,item)
    require(frames['sink']==vector([receipt(t,frames['copy'])+Q(recv)]),'sink')
    origin,_,_,_,stamp,ts,ps,tp,pp = r.words(x,448,9)
    require(0<ts<=tp<=te<U and 0<ps<=pp<=pe<U and 0<origin<origin+stamp<=end<U,'ends')
    require((recv==release==U) if drop else origin+stamp<=recv<=release<=end,'release')
    require(r.words(x,552,4)==(owner,2*t,2*t+1,0),'owner')
    samples = frames['samples']
    require(len(samples)==218,'sample length')
    first,last = [r.words(samples,j,1)[0] for j in (20,127)]
    require(samples==vector([Q(t,i,stamp,owner,2,0,0,98 if t else 3,1)+V([2])
            +r.text('CLOCK_MONOTONIC_RAW') for i,stamp in enumerate((first,last))]),'sample')
    quiet = frames['quiet']
    require(len(quiet)==52,'quiet length')
    a,b = r.words(quiet,36,2)
    require(quiet==vector([Q(U,t//8,t//8,0,a,b)]),'quiet identity')
    require(0<a and b-a>=200000000 and b<=first<=origin and end<=last<U,'chronology')
