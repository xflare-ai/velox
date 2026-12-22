"""Fail closed on changes to the reviewed x86-64 release lowering."""

from hashlib import sha256
import re
import subprocess
import sys
from pathlib import Path

# Anchored to the archived 44298fa74 release excerpts. Never refresh
# automatically from the executable being checked.
EXCERPTS = {
    "clock": "994768ce74c2fdfb3eb6b5f270b28a52fabf1560cdd122951b61fd1b94f7ea13",
    "entry": "6944678110f04edab37751589ffc27a98eeebb76940deee622948bcb2f3e8b3d",
    "snapshot": "fe88c81ef6db40862b18b38efe90d1cbc23769c2fa5561b3572535de0e4bd8ae",
    "exit": "e2e1ba4a6fa07c16cbd0a2276a0d28980670bbf3f3acebf818754c9f7739c936",
    "retry": "e03fdfa88eb16a202911ea1f38fe703a4abb5dbcd268537c81a8a55fa3e9207c",
}
BASE_BINARY = "3e9d73cebcda4545fe784f4896aaadc002ba1fd5197e5a37c5bae7d3ff69392c"
FIX1_BINARY = "9e56449608ee8521ae8e12ab4e8cf06d712caf94bb442cad6df01ad1425e8bfb"


# Pin both the helper and caller. A helper-only check misses compiler
# initialization of the disengaged optional before the call.
FIX2_BINARY = "d6140547ff114f0ab44e0c14cd521bd39c2e76d8fdb5349ca1b1c19b825846fe"
LIVE_BINARY = "9f982b9547f8154b0793320daf23b03534f2e9aa88f925c940bd288b7f677227"
CANDIDATE_BINARY = "2f4aa36988b6f66b1f8e7b7e2f25df4f8cb5faa71bcc331b4306f6de68c4b3ec"
LIVE_RUNNER = "8b06a38850728f9ca1e2e3b6afa741e3c36b29753b01d39aa0f873b8a47a59b8"
FIX2_RUNNER = "3832f2be2fcc8da5930fc244d3de0ed40dc90ced0536999fd795500dacf23d2e"
WALL_EXCERPTS = {
    "sink": "523bd76bc5b24369fa58c517293a1632cc727ee9e68d886b8ac5efa851b50357",
    "runner": "a0f823cad196b59cffb8a8ef0415084f8aee6815a73c82b3db461b545f79f484",
}


def require(ok, why):
    if not ok:
        raise SystemExit("UNRESOLVED: " + why)


def extract(binary, directory, *, wall=False):
    symbols = subprocess.check_output(["nm", "-CS", binary], text=True)
    patterns = {
        "entry": "c60::Listener::request<false>",
        "exit": "c60::Listener::request<true>",
        "snapshot": "c60::Listener::sample()",
        "retry": "::rd::counter<facebook::velox::memtraffic::test::rd::Live>",
        "clock": "::rd::now(int)",
    }
    if wall:
        patterns.update(
            sink="TpcdsCell::startSelectiveWall(", runner="TpcdsCell::runSelective()"
        )
    result = {}
    for name, pattern in patterns.items():
        matches = [s for s in symbols.splitlines() if pattern in s]
        if name == "runner":
            matches = [s for s in matches if s.endswith(pattern)]
        require(len(matches) == 1 or name == "clock" and matches, name + " symbols")
        for line in matches:
            address, size = [int(w, 16) for w in line.split()[:2]]
            if name == "clock" and not all(
                f"call   {address:x} " in result[k] for k in ("entry", "exit")
            ):
                continue
            code = subprocess.check_output(
                [
                    "objdump",
                    "-dC",
                    "--no-show-raw-insn",
                    f"--start-address={address}",
                    f"--stop-address={address+size}",
                    binary,
                ],
                text=True,
            )
            (directory / (name + ".asm")).write_text(code)
            result[name] = code
        require(name in result, name)
    return result


def normalize(code):
    """Keep all instructions, operands and relative branch targets across relinks."""
    lines = re.findall(r"^\s*([a-f0-9]+):\s+(.+)$", code, re.M)
    require(lines, "empty disassembly")
    start = int(lines[0][0], 16)
    out = []
    for address, instruction in lines:
        text = " ".join(instruction.split())
        # Resolve internal destinations as offsets. External calls keep symbols.
        target = re.fullmatch(r"(j\w+|call) ([a-f0-9]+) <(.+)>", text)
        if target:
            op, dest, symbol = target.groups()
            if start <= int(dest, 16) <= int(lines[-1][0], 16):
                text = f"{op} +{int(dest,16)-start:x}"
            else:
                text = f"{op} <{symbol}>"
        # Constant locations and objdump's nearest symbol vary with link layout.
        text = re.sub(r"-?0x[0-9a-f]+\(%rip\)", "REL(%rip)", text.split(" # ")[0])
        out.append(f"{int(address,16)-start:x} {text}")
    return "\n".join(out) + "\n"


def check_excerpt(name, code):
    digest = sha256(normalize(code).encode()).hexdigest()
    require(EXCERPTS[name] == digest, name + " changed, independent review required")


def check_wall(code, *, fingerprint=CANDIDATE_BINARY):
    for name, pin in WALL_EXCERPTS.items():
        if name == "runner":
            pin = {FIX2_BINARY: FIX2_RUNNER, LIVE_BINARY: LIVE_RUNNER}.get(
                fingerprint, pin
            )
        require(
            sha256(normalize(code[name]).encode()).hexdigest() == pin,
            name + " changed, independent review required",
        )

    def site(name, pattern):
        hits = re.findall(r"^\s*([0-9a-f]+):\s+" + pattern, code[name], re.M)
        require(len(hits) == 1, name + " site " + pattern)
        return int(hits[0], 16)

    empty = site("runner", r"movb\s+\$0x0,-0x80bd8\(%rbp\)(?=\n\s*[0-9a-f]+:\s+movq)")
    call = site("runner", r"call\s+[0-9a-f]+ <.*::startSelectiveWall\(")
    task = site("runner", r"call\s+[0-9a-f]+ <.*::Task::create\(")
    raw = site("sink", r"call\s+[0-9a-f]+ <clock_gettime@plt>")
    count = site("sink", r"mov\s+\$0xc9,%ecx")
    clear = site("sink", r"rep stos %rax,%es:\(%rdi\)")
    engaged = site("sink", r"movb\s+\$0x1,0x648\(%rbx\)")
    require(
        empty < call < task
        and raw < count < clear < engaged
        and "$0x4,%edi" in code["sink"],
        "RAW before output construction",
    )
    print(f"Optional empty {empty:#x}, helper call {call:#x}, task creation {task:#x}")
    print(
        f"RAW {raw:#x}, 201 qwords (Saved and two Checks) cleared {clear:#x}, engaged {engaged:#x}"
    )


def endpoint(name, code):
    check_excerpt(name, code)
    ins = [
        (int(a, 16), s) for a, s in re.findall(r"^\s*([a-f0-9]+):\s+(.+)$", code, re.M)
    ]
    index = {a: i for i, (a, _) in enumerate(ins)}

    def one(pattern):
        hits = [i for i, (_, s) in enumerate(ins) if pattern in s]
        require(len(hits) == 1, name + " " + pattern)
        return hits[0]

    t0 = one("clock_gettime@plt")
    sample = one("::sample()")
    commit = one("mfence") - 1
    t1 = one("::now(int)")
    store = ins[commit][1]
    dest = r"0xc8c0\(%rbx\)" if name == "entry" else r"\(%rbx,%rax,8\)"
    require(re.fullmatch(r"mov\s+%r\w+," + dest, store), name + " release destination")
    if name == "exit":
        require("$0x18c8,%rax" in ins[commit - 1][1], "row version base")
    require(ins[commit + 2][1] == "lfence" and "$0x4,%edi" in code, "fences or RAW")
    # Walk both sides of every branch except the two immutable clock selectors.
    # RAW t0 is laid out after its LFENCE and branches backwards to it.
    pending = [(0, 0)]
    seen = set()
    reached = False
    while pending:
        i, state = pending.pop()
        if (i, state) in seen:
            continue
        seen.add((i, state))
        addr, s = ins[i]
        op = s.split()[0]
        if i == t0:
            require(state == 0, "t0")
            state = 1
        elif op == "lfence" and state == 1:
            state = 2
        elif i == sample:
            require(state == 2, "snapshot before t0 fence")
            state = 3
        elif i == commit:
            require(state == 3, "commit before sample")
            state = 4
        elif i == commit + 1:
            require(state == 4, "bypassed commit")
            state = 5
        elif i == commit + 2:
            require(state == 5, "bypassed mfence")
            state = 6
        elif i == t1:
            require(state == 6, "unordered t1")
            reached = True
            continue
        elif "__stack_chk_fail" in s:
            continue
        elif op == "call":
            require(
                state == 2 and ("pthread_self" in s or "::matches(" in s),
                "unexpected call " + s,
            )
        elif state == 6:
            require(
                op.startswith("cmp") or not re.search(r",[^,]*\(%rbx", s), "late store"
            )
        if op.startswith("j"):
            target = int(s.split()[1], 16)
            require(target in index, "unexpected jump")
            pending.append((index[target], state))
            if op == "jmp" or (
                state in (0, 6) and "$0x0,0x20(" in ins[i - 1][1] and op == "je"
            ):
                continue
        if op == "ret":
            require(state < 4, "missing t1")
        else:
            pending.append((i + 1, state))
    require(reached, name + " unreachable")
    print(
        name,
        "RAW t0, fenced snapshot, release, MFENCE, LFENCE, RAW t1",
        *(hex(ins[i][0]) for i in (t0, sample, commit, commit + 1, commit + 2, t1)),
    )


def main(binary, out):
    directory = Path(out)
    directory.mkdir(parents=True, exist_ok=True)
    digest = sha256()
    with open(binary, "rb") as src:
        for block in iter(lambda: src.read(1024**2), b""):
            digest.update(block)
    fingerprint = digest.hexdigest()
    print("Binary SHA256", fingerprint)
    require(
        fingerprint
        in (BASE_BINARY, FIX1_BINARY, FIX2_BINARY, LIVE_BINARY, CANDIDATE_BINARY),
        "unrecognized binary, independent review required",
    )
    candidate = fingerprint in (FIX2_BINARY, LIVE_BINARY, CANDIDATE_BINARY)
    code = extract(binary, directory, wall=candidate)
    require(
        code.keys()
        == (EXCERPTS.keys() | (WALL_EXCERPTS.keys() if candidate else set())),
        "missing excerpt",
    )
    for name, text in code.items():
        if name in EXCERPTS:
            check_excerpt(name, text)
        (directory / (name + ".normalized")).write_text(normalize(text))
    print("Five normalized request excerpts match 44298fa74")
    if candidate:
        check_wall(code, fingerprint=fingerprint)
    else:
        print("Historical request ordering only. No sink ordering acceptance.")
    require(
        "clock_gettime" in code["clock"] and "$0x4,%edi" in code["clock"], "RAW helper"
    )
    snap = code["snapshot"]
    require(
        snap.count("lfence") == 2 and "::rd::counter<" in snap and "$0x4," in snap,
        "four-slot path",
    )
    retry = code["retry"]
    require(retry.count("rdpmc") == 1 and "$0x7," in retry, "eight attempts")
    branches = re.findall(r"jne\s+([a-f0-9]+) ", retry)
    require(
        any(
            branches.count(t) >= 2
            and re.search(r"\n\s*" + t + r":.*\n.*\n.*\n.*\$0x7,", retry)
            for t in branches
        ),
        "odd and changed sequence retry join",
    )
    print("Shared four-slot snapshot and both seqlock retry paths inside sample()")
    for k in ("entry", "exit"):
        endpoint(k, code[k])
    require(
        not candidate,
        "binary matches candidate pin, pending independent review",
    )


if __name__ == "__main__":
    main(*sys.argv[1:])
