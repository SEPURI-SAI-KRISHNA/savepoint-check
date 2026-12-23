"""Turns the ${table} placeholders of pairs.py into connector options and adds the test sink."""
import re
import tempfile
from pathlib import Path

from savepoint_check import planner

HERE = Path(__file__).resolve().parent
NAME = r"`?([A-Za-z_][\w$]*)`?"


def fill(sql):
    """JSON files watched as sources, 'capture' sinks. Nothing is read or written: the jobs are only planned."""
    code = planner.without_comments(sql)
    if "${" not in code:
        return sql
    sinks = set(re.findall(r"\bINSERT\s+INTO\s+" + NAME, code, re.I))
    root = (Path(tempfile.gettempdir()) / "savepoint-check-tests").resolve()

    def options(m):
        t = m.group(1)
        if t in sinks:
            return f"'connector' = 'capture', 'dir' = '{root.as_posix()}/out/{t}'"
        (root / "in" / t).mkdir(parents=True, exist_ok=True)
        return (f"'connector' = 'filesystem', 'path' = '{(root / 'in' / t).as_uri()}', 'format' = 'json', "
                "'json.timestamp-format.standard' = 'SQL', 'source.monitor-interval' = '100 ms'")
    return re.sub(r"\$\{\s*([\w$]+)\s*\}", options, code)


def facts(pairs):
    pairs = [{**p, "old": fill(p["old"]), "new": fill(p["new"])} for p in pairs]
    return planner.facts(pairs, jars=[planner.compiled(HERE / "java"), HERE / "resources"])
