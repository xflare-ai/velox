"""Deterministic synthetic manifests. Live approval cannot use these masters."""
import sys,struct,hashlib,os
from pathlib import Path
from functools import lru_cache
F=Path(os.environ['C68B_V2'])
sys.path.insert(0,str(F))
import decode as v
def Q(*values):return struct.pack('<%dQ'%len(values),*(x&v.MASK for x in values))
def V(vals):return struct.pack('<I',len(vals))+Q(*vals)
def H(x):return hashlib.sha256(x).digest()
calls=((F.parent if F.name=='fix2' else F)/'fixa2/calls.bin').read_bytes()
v.need(H(calls).hex()=='fef327fa86a2e1a631a73d345597be8cdc7e3d83e3e986a3ac7ad74dfd902b65')
bykey={(*key[:3],n):i for i,(key,tag,ids) in enumerate(v.strata) for n in ids}
keys=[struct.unpack_from('<4Q',calls,i*128+24) for i in range(7536)]
mapping=[(bykey[k],k[3]) for k in keys]
@lru_cache(None)
def draw(b,r):
    data=bytearray(Q(b,r))
    table,_,_=v.plan(b,r,False)
    for key,pool in sorted(v.groups.items()):
        seed=v.seed('select',b,r,*key)
        d=64 if key[3] else 32
        chosen=v.shuffle(sorted(pool),(len(pool)+d-1)//d,seed)
        if key[0] and key[2] in (3,4) and key[3] and not chosen[0]:
            chosen=v.shuffle(sorted(pool),2,seed)
        data+=Q(*key,seed)+V(chosen)
    for p,o,m,c,s,_,_,n,q,_,_,chosen in table:
        data+=Q(p,o,m,c,'UZR'.index(s),n,q)+V(chosen)
    return bytes(data)
def plan(t):
    b,l,r=v.tasks[t]
    table,sel,_=v.plan(b,r,l in 'BD')
    bits=bytes(int(n in sel[k]) for k,n in mapping)
    strata=b''.join(Q(p,o,m,c,'UZR'.index(s),node,driver,n,q,*(w or [v.MASK]*2)) for p,o,m,c,s,node,driver,n,q,w,_,_ in table)
    return Q(b,r,ord(l)-65,v.orders[b+1].index(l))+H(draw(b,r))+strata+bits
orders=Q(v.seed('order',0),v.seed('order',1))+Q(*(ord(l)-65 for order in v.orders for l in order))
if __name__=='__main__':
    root=Path(sys.argv[1])
    root.mkdir()
    for name,data in [('orders',orders),('draws',b''.join(draw(b,r) for b in range(-1,48) for r in range(8))),
                      ('keys',b''.join(Q(*key,k) for key,(k,n) in zip(keys,mapping))),
                      ('plans',b''.join(map(plan,range(1568))))]:
        (root/(name+'.bin')).write_bytes(data)
        print(name,len(data),H(data).hex())
