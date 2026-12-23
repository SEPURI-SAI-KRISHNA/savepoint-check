"""Prints the verdict for pairs, for reading by a person: run_pairs.py [start:stop | name ...] [-v]"""
import sys, time
from pathlib import Path
sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1] / "src")]
from savepoint_check import cli as check
from fixtures import facts
from pairs import PAIRS
args = [a for a in sys.argv[1:] if a != "-v"]
names = list(PAIRS)
if args and ":" in args[0]:
    a, b = args[0].split(":")
    names = names[int(a or 0):int(b or len(names))]
elif args:
    names = args
t = time.time()
for n, f in zip(names, facts([{"old": PAIRS[n][0], "new": PAIRS[n][1]} for n in names])):
    r = check.judge(f)
    want, allow, words = PAIRS[n][2:]
    ok = r["verdict"] == want and allow in (None, r["verdict_allow_non_restored"]) and words in str(r)
    print(f"{'ok  ' if ok else 'DIFF'} {n}: {r['verdict']} / {r['verdict_allow_non_restored']} (want {want} / {allow})")
    if "-v" in sys.argv or not ok:
        print(check.explain(r).replace("\n", "\n        "), r.get("trace", ""))
print(round(time.time() - t, 1), "s")
