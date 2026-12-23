"""python -m unittest discover -s tests   (one JVM at a time), or one part: python tests/test_check.py Pairs.test_part_1"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "src")]
from savepoint_check import cli as check, meaning, planner  # noqa: E402
from fixtures import facts as plan  # noqa: E402
from pairs import PAIRS, PAY, REF, TOP, sql  # noqa: E402

PARTS = 5
REFUSED_BY_1_20 = {"ttl_hint_added"}  # Flink 1.20 cannot add a state TTL to existing state, 2.2 can
EXAMPLE = HERE.parent / "examples" / "sum-to-max"


def ids(side):
    return [o["id"] for o in side["operators"]]


class Pairs(unittest.TestCase):
    """Every pair: expected verdicts, expected words, and the IDs of the path that executeSql takes."""

    def part(self, k):
        names = list(PAIRS)[k::PARTS]
        facts = plan([{"old": PAIRS[n][0], "new": PAIRS[n][1], "real_path": True} for n in names])
        for n, f in zip(names, facts):
            want, allow, words = PAIRS[n][2:]
            if n in REFUSED_BY_1_20 and planner.flink_version().startswith("1.20."):
                want = allow = "FLINK_WILL_REFUSE"
            with self.subTest(pair=n):
                r = check.judge(f)
                self.assertEqual((r["verdict"], r["verdict_allow_non_restored"]), (want, allow), check.explain(r))
                self.assertIn(words, json.dumps(r, ensure_ascii=False))
                self.assertNotIn("trace", r)
                for side in ("old", "new"):
                    if "operators" in f[side]:
                        self.assertEqual(sorted(ids(f[side])), f[side]["real_path_ids"])

    def test_part_0(self): self.part(0)
    def test_part_1(self): self.part(1)
    def test_part_2(self): self.part(2)
    def test_part_3(self): self.part(3)
    def test_part_4(self): self.part(4)


class Ids(unittest.TestCase):
    def test_ids_do_not_depend_on_what_the_jvm_planned_before(self):
        a, b = sql(PAY, REF), sql(TOP)
        first = plan([{"old": a, "new": b}])[0]
        second = plan([{"old": b, "new": a}])[0]
        self.assertEqual(ids(first["old"]), ids(second["new"]))
        self.assertEqual(ids(first["new"]), ids(second["old"]))


class Savepoint(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="savepoint-check-test-"))
        self.addCleanup(shutil.rmtree, self.dir, True)

    def test_savepoint_of_this_and_of_another_job(self):
        sp = str(self.dir / "sp")
        mx = sql(PAY.replace("SUM(", "MAX("))
        more = sql(PAY.replace("SUM(fare)", "SUM(fare) + COUNT(*)"))
        f = plan([{"old": sql(PAY), "new": sql(PAY), "write_savepoint": sp, "savepoint": sp},
                           {"old": sql(PAY), "new": mx, "savepoint": sp},
                           {"old": sql(PAY), "new": more, "savepoint": sp},
                           {"old": sql(TOP), "new": sql(TOP), "savepoint": sp}])
        r = [check.judge(x) for x in f]
        self.assertEqual([x["verdict"] for x in r], ["SAFE", "SILENTLY_WRONG", "FLINK_WILL_REFUSE", "CANNOT_TELL"])
        agg = [o for o in f[0]["new"]["operators"] if o["keyed"]][0]
        self.assertEqual(agg["restore_from"], "savepoint")
        # The two queries have the same shape and therefore the same IDs; only the stored states tell them apart.
        self.assertEqual(ids(f[0]["old"])[:4], ids(f[3]["old"])[:4])
        self.assertIn("does not hold the state", r[3]["summary"])


class CommandLine(unittest.TestCase):
    """The example of the README, with connectors that ship with Flink."""

    def run_tool(self, new, *more):
        return subprocess.run([sys.executable, "-m", "savepoint_check", "--old", str(EXAMPLE / "old.sql"), "--new", str(new), *more],
                              capture_output=True, text=True, env={**os.environ, "PYTHONPATH": str(HERE.parent / "src")})

    def test_report_and_exit_codes(self):
        d = Path(tempfile.mkdtemp(prefix="savepoint check "))
        self.addCleanup(shutil.rmtree, d, True)
        for new, code, verdict in (("new.sql", 2, "SILENTLY_WRONG"), ("old.sql", 0, "SAFE")):
            p = self.run_tool(EXAMPLE / new, "--explain", "--report", str(d / "report.json"))
            self.assertEqual(p.returncode, code, p.stderr)
            r = json.loads((d / "report.json").read_text(encoding="utf-8"))
            self.assertEqual(r["verdict"], verdict)
            self.assertTrue({"old_id", "new_id", "name", "computes", "status"} <= set(r["operators"][0]))
        p = self.run_tool(d / "missing.sql")
        self.assertEqual(p.returncode, 1)
        self.assertIn("savepoint-check failed", p.stderr)


class Renames(unittest.TestCase):
    def test_answers_to_the_question(self):
        old, new = PAIRS["column_renamed_in_ddl"][:2]
        f = plan([{"old": old, "new": new}])[0]
        self.assertEqual(check.judge(f)["verdict"], "CANNOT_TELL")
        self.assertEqual(check.judge(f, renamed=["trips.fare=price"])["verdict"], "SAFE")
        self.assertEqual(check.judge(f, not_renamed=["trips.fare"])["verdict"], "SILENTLY_WRONG")
        wrong = check.judge(f, renamed=["trips.fare=other"])
        self.assertEqual(wrong["verdict"], "CANNOT_TELL")
        self.assertIn("was ignored", str(wrong["warnings"]))


class Rows(unittest.TestCase):
    """Rules that need no JVM."""
    T = ("table", "t")

    def test_loosened(self):
        def f(*terms):
            return meaning.add_filter(self.T, terms)
        for old, new, want in ((f("(10 < x)"), f("(5 < x)"), True), (f("(5 < x)"), f("(10 < x)"), False),
                               (f("(5 < x)", "(y = 1)"), f("(5 < x)"), True), (f("(5 < x)"), f("(5 < x)", "(y = 1)"), False),
                               (f("(x < 5)"), f("(x <= 5)"), True), (f("(x <= 5)"), f("(x < 5)"), False), (f(), f("(x < 5)"), False),
                               (self.T, ("union", self.T, ("table", "u")), True), (("union", self.T, ("table", "u")), self.T, False)):
            self.assertEqual(meaning.only_loosened(old, new), want, (old, new))

    def test_row_type_text(self):
        t = "ROW<`a` BIGINT NOT NULL, `b,x` ROW<`c` INT, `d` DECIMAL(10, 2)>, `e` ARRAY<VARCHAR(3)>>"
        self.assertEqual([n for n, _ in meaning.row_fields(t)], ["a", "b,x", "e"])


if __name__ == "__main__":
    unittest.main()
