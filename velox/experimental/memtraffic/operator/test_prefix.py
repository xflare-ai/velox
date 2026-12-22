"""Exercise observed archive layouts at both boundaries and inside the panel."""
from replay import *

root = Path(sys.argv[1])
pin, results, (source, *_) = manifest(root, 1568)
offset = 0
with (root/'out/records.bin').open('rb') as records:
    for t in range(1568):
        size, = words(source, 56*t+16, 1)
        if t in (0, 783, 1567):
            records.seek(offset)
            raw = records.read(size)
            need(classify(raw,t,set(),pin,results)['status'] == v.OK)
            suffix = list(range(t+1,1568))

            def check(data, want):
                try:
                    got = classify(data,t,set(),pin,results,suffix)['status']
                except ValueError as exc:
                    got = str(exc)
                need(got == want, (t,got,want))
                print(t, got)

            failed = bytearray(raw)
            failed[128:136] = Q(2)
            failed[20456:20464] = Q(19)
            for reason, verdict in [(512,I), (1536,U), (2048,U), (516,U)]:
                failed[20520:20528] = Q(reason)
                check(failed, verdict)
            failed[20520:20528] = Q(8)
            failed[65536+120] ^= 1
            check(failed, I)
            refused = bytearray(raw[:65536])
            refused[96:136] = Q(0,0,0,0,1)
            refused[328:448] = H(b'') + Q(14695981039346656037) + bytes(80)
            refused[456:480] = Q(MAX,MAX,MAX)
            refused[904:984] = bytes(80)
            refused[984:6024] = (Q(0,MAX,MAX)+bytes(816))*6
            for k in range(84):
                i = 6024+k*160+88
                refused[i:i+72] = bytes(72)
            refused[19464:20456] = bytes(992)
            for err in (2,22,95,19,16,28,1):
                refused[20456:20528] = Q(2,err,0,0,0,MAX,MAX,MAX,1)
                check(refused, U if err == 1 else 'REFUSED')
            refused[936:944] = Q(1)
            check(refused,U)
        offset += size
for name in ['pre-audit','post-audit','entry-only']:
    print(name, stopped((Path(os.environ['C68B_REF'])/(name+'.bin')).read_bytes(), range(9,1568)))

# Direct failure slots are fixed width. Exercise errno, EOF and short positives
# without executing a syscall. Read errors are unresolved even with bad bytes.
pre = (Path(os.environ['C68B_REF'])/'pre-audit.bin').read_bytes()
good = (Path(os.environ['C68B_REF'])/'success.bin').read_bytes()
for size,err,want in [(0,0,U),(MAX,5,U),(16,0,I)]:
    x = bytearray(pre)
    x[1824:2664] = Q(1,15,16,size,err)+bytes(88)+Q(1)+good[1960:2312]+bytes(352)
    x[20520:20528] = Q(16)
    x[20504:20520] = Q(MAX,MAX)
    need(stopped(x,range(9,1568))==want)
    print('partial-direct',size,err,want)
