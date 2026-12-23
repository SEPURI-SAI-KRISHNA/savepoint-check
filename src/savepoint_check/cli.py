"""Warns, before deployment, what happens when an ordinary Flink SQL job is changed and restored from a savepoint.

savepoint-check --old old.sql --new new.sql [--explain] [--report report.json] [--savepoint DIR] [--conf KEY=VALUE]

Exit codes: 0 SAFE, 2 unsafe (FLINK_WILL_REFUSE or SILENTLY_WRONG), 4 CANNOT_TELL, 1 the tool itself failed.
"""
import argparse
import difflib
import json
import os
import re
import sys
import traceback
from pathlib import Path

from . import __version__, planner
from .meaning import Plan, human, only_loosened, rows_diff, type_text

SAFE, REFUSE, WRONG, UNKNOWN = "SAFE", "FLINK_WILL_REFUSE", "SILENTLY_WRONG", "CANNOT_TELL"
EXIT = {SAFE: 0, REFUSE: 2, WRONG: 2, UNKNOWN: 4}


class Op:
    """One runtime operator with the plan node it came from."""

    def __init__(self, facts, plan):
        self.id = facts["id"]
        self.facts = facts
        self.plan = plan
        self.node = facts["exec_node"]
        self.type = plan.kinds.get(self.node, "?")
        self.states = {k: v for k, v in (facts.get("states") or {}).items() if k != "(key)"}
        self.keyed = bool(facts["keyed"]) and (bool(self.states) or bool(facts.get("open_error")))
        self.other = facts.get("non_keyed_state")
        self.is_source = self.other == "source position"
        self.is_sink = self.type in ("sink", "legacy-sink")
        self.stateful = self.keyed or bool(self.other)
        name = re.sub(r"\[\d+\]", "", facts["name"] or "")
        table = plan.tables.get(self.node)
        self.name = name + (f" of {table.name}" if table and table.name not in name else "")

    @property
    def meaning(self):
        roles = self.plan.states.get(self.node, {})
        for role in roles:
            if role != "sink" and role in self.facts["name"]:
                return roles[role]
        return roles.get("sink" if self.is_sink else "main")

    def computes(self):
        if self.is_source:
            return f"reads {self.plan.tables[self.node].name}"
        if self.keyed and self.meaning:
            return self.meaning.text()
        text = re.sub(r"^\[\d+\]:", "", self.facts.get("description") or "")
        return text if len(text) < 300 else text[:297] + "..."


def table_diff(a, b):
    """What tells two tables apart, for a message."""
    if a.name != b.name:
        return f"{a.name} and {b.name} are different tables"
    x, y = dict(a.identity), dict(b.identity)
    return f"{a.name}: " + ", ".join(f"{k} was {x.get(k)}, now {y.get(k)}" for k in sorted(set(x) | set(y)) if x.get(k) != y.get(k))


def finding(kind, op, what, effect, limited=False):
    return {"kind": kind, "operator": op.name if op else None, "operator_id": op.id if op else None,
            "what_changed": what, "effect": effect, **({"limited": True} if limited else {})}


# ------------------------------------------------------------------ one matched stateful operator

EFFECT = {
    "computes": "the stored value goes on being updated as if it had been produced by the new function",
    "grouped by": "stored values are filed under the old key, so groups of the new query pick up unrelated values or start at zero",
    "partitioned by": "stored rows are filed under the old key, so new partitions pick up unrelated rows or start empty",
    "one row per": "stored rows are filed under the old key, so the new key finds unrelated rows or none",
    "primary key": "stored rows are filed under the old key",
    "left key": "stored left rows are filed under the old join key, so matches are missed or made with the wrong rows",
    "right key": "stored right rows are filed under the old join key, so matches are missed or made with the wrong rows",
    "window": "values collected for the old windows are counted into the new ones",
    "ordered by": "only the best rows by the old order were kept; the best rows by the new order may be gone",
    "ordered by and frame": "rows and running values kept for the old frame are used for the new one",
    "keeps": "the kept row was chosen by the old rule",
    "join type": "rows sent before the savepoint follow the old join type and are never corrected",
    "match counts for condition": "stored match counts were made with the old condition, so padded rows appear or vanish wrongly",
    "time bounds": "rows outside the old bounds are already gone, so some matches of the new query are missed",
    "strategy": "the new operator uses other state names and does not see the old rows",
    "pattern": "half-finished matches in the state follow the old pattern",
    "pattern steps": "half-finished matches in the state were accepted by the old conditions",
    "distinct bookkeeping": "distinct counters are stored in another form with and without retractions",
    "stored columns": "old rows in the state are read with the new column meaning",
    "left columns": "old left rows in the state are read with the new column meaning",
    "right columns": "old right rows in the state are read with the new column meaning",
    "upsert key": "stored rows are compared by another key, so a retraction may remove the wrong row or none",
    "left row identity": "stored left rows are filed under another unique key",
    "right row identity": "stored right rows are filed under another unique key",
}


def list_diff(label, a, b):
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)) and len(a) == len(b):
        word = {"computes": "value", "ordered by": "sort key"}.get(label, "column")
        d = [f"{word} {k + 1} was {human(x)}, now {human(y)}" for k, (x, y) in enumerate(zip(a, b)) if x != y]
        return f"{label}: " + "; ".join(d[:4])
    show = lambda v: human(", ".join(v) if isinstance(v, (list, tuple)) else v) or "nothing"
    return f"{label}: was {show(a)}, now {show(b)}"


def compare(new_op, a, b):
    """Differences in meaning between the state an operator wrote (a) and what the new operator expects (b)."""
    if a is None or b is None:
        return [finding("unknown", new_op, "the meaning of this state could not be worked out", "check it by hand")], []
    if a.kind != b.kind:
        return [finding("wrong_meaning", new_op, f"the state belonged to: {a.text()}; the new operator is: {b.text()}",
                        "another kind of operator now sits at this position; its state is ignored or misread")], []
    wrong, notes = [], []
    for label in list(a.parts) + [k for k in b.parts if k not in a.parts]:
        x, y = a.parts.get(label), b.parts.get(label)
        if x == y:
            continue
        if label.endswith("rows"):
            side = label[:-4].strip()
            for d in rows_diff(x, y):
                wrong.append(mixed(new_op, (side + " input: " if side else "") + d))
        elif label == "keeps ranks" and a.bounds and b.bounds:
            wider = b.bounds[1] > a.bounds[1] or b.bounds[0] < a.bounds[0]
            wrong.append(finding("wrong_meaning", new_op, list_diff(label, x, y),
                                 "rows ranked beyond the old limit were never stored, so they stay missing" if wider else
                                 "rows already written for the dropped ranks are never removed from the output"))
        elif label == "time bounds" and a.bounds and b.bounds and b.parts.get("join type") == "INNER" \
                and a.bounds[0] <= b.bounds[0] <= b.bounds[1] <= a.bounds[1]:
            notes.append(f"{new_op.name}: narrower {list_diff(label, x, y)}. Stored rows cover the new bounds; rows already written stay")
        else:
            wrong.append(finding("wrong_meaning", new_op, list_diff(label, x, y), EFFECT.get(label, "the stored data has another meaning now")))
    if a.rows != b.rows:
        wrong += [mixed(new_op, d) for d in rows_diff(a.rows, b.rows)]
    if a.kind.startswith(("window", "interval", "session")):
        for f in wrong:
            f["limited"] = True
            f["effect"] += ". Only windows still open at the savepoint are affected"
    if not wrong and a.marks != b.marks:
        show = lambda m: human("; ".join(f"{c}: {w}" for c, w in m)) or "none"
        wrong.append(finding("mixed_history", new_op, f"watermark was {show(a.marks)}, now {show(b.marks)}",
                             "rows dropped as late, and windows closed, under the old watermark stay that way; "
                             "only results near late rows differ", limited=True))
    return wrong, notes


def mixed(op, what):
    return finding("mixed_history", op, what,
                   "rows read before the savepoint went into the state under the old rule and are not re-checked; "
                   "only new rows follow the new rule")


# ------------------------------------------------------------------ the whole job

def fresh_start(table):
    """Where a source without a saved position begins to read."""
    o = table.options
    c = o.get("connector", "")
    if c == "filesystem" or o.get("scan.startup.mode") in ("earliest-offset", "earliest", "initial"):
        return "beginning"
    return "unknown"


def likely_renames(old_plan, new_plan):
    """{(table identity, new column): (table name, old column)} for source columns that vanished while another one of
    the same type appeared in the same place. Only the user knows whether both hold the same data."""
    def sources(plan):
        return {t.identity: t for i, t in plan.tables.items() if plan.kinds[i] != "sink"}
    out, before = {}, sources(old_plan)
    for ident, t in sources(new_plan).items():
        if ident not in before:
            continue
        a, b = ([(c, type_text(d)) for c, d in x.columns] for x in (before[ident], t))
        gone, came = {c for c, _ in a} - {c for c, _ in b}, {c for c, _ in b} - {c for c, _ in a}
        for tag, i, j, k, m in difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
            if tag == "replace" and j - i == m - k:
                for (x, tx), (y, ty) in zip(a[i:j], b[k:m]):
                    if x in gone and y in came and tx == ty:
                        out[(ident, y)] = (before[ident].name, x)
    return out


class Check:
    def __init__(self, facts, renames=None):
        self.old_plan = Plan(facts["old"]["plan"], facts["old"].get("changelog"))
        known = {t.identity: t.name for t in self.old_plan.tables.values()}
        self.new_plan = Plan(facts["new"]["plan"], facts["new"].get("changelog"), known, renames)
        self.old = [Op(o, self.old_plan) for o in facts["old"]["operators"]]
        self.new = [Op(o, self.new_plan) for o in facts["new"]["operators"]]
        self.old_by_id = {o.id: o for o in self.old}
        self.new_by_id = {o.id: o for o in self.new}
        self.saved = facts.get("savepoint")
        self.settings = facts.get("settings") or ({}, {})
        self.warnings = []
        self.old_output = []        # rows already written that differ from what the new query would write
        self.refusals = []          # in every mode
        self.unmapped = []          # strict mode only
        self.wrong = []
        self.unknown = []
        self.status = {}            # new operator id -> status

    def run(self):
        self.check_savepoint()
        self.check_ids()
        position = self.check_sources()
        self.check_states(position)
        self.check_sinks(position)
        self.check_functions()
        self.check_settings()
        self.started_over = sorted({self.new_plan.tables[s].name for s, p in position.items() if p == "reread"})
        if self.started_over:
            self.warnings.append(f"{', '.join(self.started_over)} loses its saved position. The answer assumes that it is read again "
                                 "from the very beginning and still holds all old data")

    # ---- the savepoint, if there is one

    def check_savepoint(self):
        if self.saved is None:
            return
        saved = {s["id"]: s for s in self.saved if s["has_state"]}
        if any(s.get("uid") for s in self.saved):
            self.unknown.append(finding("unknown", None, "the savepoint was written by a job with explicit operator uids (a compiled plan)",
                                        "this tool judges jobs with automatic IDs"))
        mine = {o.id for o in self.old if o.stateful}
        missing, extra = mine - set(saved), set(saved) - set(self.old_by_id)
        if extra or (missing and not mine & set(saved)):
            names = [str(saved[i].get("name") or i) for i in sorted(extra)]
            self.unknown.append(finding("unknown", None, f"the savepoint holds operators that the old SQL does not produce: {', '.join(names) or 'all'}",
                                        "the savepoint comes from another query, Flink version or setting than the given old SQL"))
        # Automatic IDs only reflect the shape of the job, so another query can have the same ones. Its states differ.
        for i in sorted(mine & set(saved)):
            o, have = self.old_by_id[i], saved[i]["keyed_states"]
            if not o.keyed or not have or "(unread)" in have or "(unreadable)" in have:
                continue
            want = o.facts["states"]
            other = sorted(k for k in set(want) | set(have) if not k.startswith("_timer_state") and
                           (k not in have or k in want and layout(have[k]) != layout(want[k])))
            if other:
                self.unknown.append(finding("unknown", None, f"{o.name}: the savepoint does not hold the state this SQL would write "
                                            f"({', '.join(other)}; saved: {', '.join(k for k in have if k[0] not in '(_')})",
                                            "the savepoint comes from another query, Flink version or setting than the given old SQL"))
            elif any(k in want and str(have[k]) != str(want[k]) for k in have):
                self.warnings.append(f"{o.name}: column names in the savepoint differ from those of the old SQL; check that it is the right SQL")
            extra = sorted(k for k in have if k not in want)
            if extra:
                self.warnings.append(f"{o.name}: the savepoint also holds {', '.join(extra)}, which the dry run did not show")

    # ---- what Flink itself checks

    def check_ids(self):
        for o in self.old:
            n = self.new_by_id.get(o.id)
            if not o.stateful:
                continue
            if self.saved is not None and not any(s["id"] == o.id and s["has_state"] for s in self.saved):
                self.warnings.append(f"{o.name}: no state for it in the savepoint")
                continue
            if n is None:
                same = [m for m in self.new if m.keyed and o.keyed and m.meaning and o.meaning and
                        (m.meaning.kind, m.meaning.parts, m.meaning.rows) == (o.meaning.kind, o.meaning.parts, o.meaning.rows)]
                hint = f" The new query has the same operator under the ID {same[0].id}." if same else ""
                self.unmapped.append(finding("refused", o, f"no operator of the new job has the ID {o.id}",
                                             "Flink stops with 'Cannot map checkpoint/savepoint state for operator'." + hint))
            else:
                self.check_layout(o, n)

    def check_layout(self, o, n):
        limit, before = n.facts.get("max_parallelism"), o.facts.get("max_parallelism") or 128
        if limit and limit > 0 and limit != before and o.keyed:
            self.refusals.append(finding("refused", n, f"maximum parallelism was {before}, now fixed at {limit}", "Flink stops with 'Max parallelism mismatch'"))
        error = n.facts.get("restore_error")
        if error:
            self.status[n.id] = "INCOMPATIBLE_STATE"
            detail = [f"{k} was {layout(o.states[k])}, now {layout(n.states[k])}" for k in sorted(set(o.states) & set(n.states))
                      if o.states[k] != n.states[k] and not k.startswith("_timer_state")]
            if key(o) != key(n):
                detail.insert(0, f"key was {layout(key(o))}, now {layout(key(n))}")
            f = finding("refused", n, "the state layout changed: " + "; ".join(detail),
                        "Flink stops when the task starts: " + re.sub(r"[\w.]*\.(\w+)@[0-9a-f]+", r"\1", error.split(" | ")[-1])[:300])
            self.refusals.append(f)
        elif o.keyed and not n.keyed and not n.stateful:
            self.warnings.append(f"{o.name}: its state is silently dropped, because the operator with the same ID in the new job ({n.name}) keeps no state")

    # ---- sources

    def check_sources(self):
        """new source node -> 'kept', 'reread', 'new' or 'foreign'."""
        old_tables = {self.old_plan.tables[o.node].identity for o in self.old if o.is_source}
        out = {}
        for n in self.new:
            if not n.is_source:
                continue
            t = self.new_plan.tables[n.node]
            o = self.old_by_id.get(n.id)
            if o is not None and o.is_source:
                before = self.old_plan.tables[o.node]
                if before.identity == t.identity:
                    out[n.node] = "kept"
                    self.status[n.id] = "OK"
                    changed = sorted(k for k in set(before.options) | set(t.options) if before.options.get(k) != t.options.get(k))
                    if changed:
                        self.warnings.append(f"{n.name}: connector options changed: {', '.join(changed)}. The saved position wins over start options")
                else:
                    out[n.node] = "foreign"
                    self.status[n.id] = "WRONG_STATE"
                    self.wrong.append(finding("wrong_meaning", n, f"the source of {t.name} gets the saved read position of {before.name}. {table_diff(before, t)}",
                                              f"{t.name} is not resumed where it stopped: rows are read twice or skipped, and rows of {before.name} "
                                              "that were still in flight may be sent into the wrong branch"))
            else:
                out[n.node] = "reread" if t.identity in old_tables else "new"
                self.status[n.id] = "STARTS_WITHOUT_POSITION"
        return out

    def feeds(self, node, position):
        """How the sources above a plan node start."""
        return {position[s] for s in self.new_plan.sources_of(node) if s in position}

    def unknown_starts(self, node, position):
        return sorted({self.new_plan.tables[s].name for s in self.new_plan.sources_of(node)
                       if position.get(s) in ("reread", "new") and fresh_start(self.new_plan.tables[s]) != "beginning"})

    # ---- stateful operators

    def check_states(self, position):
        for n in self.new:
            if n.is_source:
                continue
            o = self.old_by_id.get(n.id)
            if not n.stateful:
                self.status.setdefault(n.id, "NO_STATE")
                continue
            feeds = self.feeds(n.node, position)
            if self.status.get(n.id) == "INCOMPATIBLE_STATE":
                continue
            broken = n.facts.get("open_error") or (o.facts.get("open_error") if o else None)
            if broken:
                self.unknown.append(finding("unknown", n, "this operator could not be opened for inspection: " + broken[:300], "its state is not judged"))
                self.status[n.id] = "UNKNOWN"
                continue
            if o is None or not o.stateful:
                self.starts_empty(n, feeds, position)
                continue
            if n.is_sink and not n.keyed and o.is_sink:
                self.sink_state(o, n)
                continue
            found, notes = compare(n, o.meaning, n.meaning)
            self.warnings += notes
            real = [k for k in n.states if not k.startswith("_timer_state")]
            absent = [k for k in real if k not in o.states]
            if not found and absent:
                found = [finding("starts_empty", n, f"state {', '.join(absent)} did not exist in the old job", "it starts empty, although the operator keeps its ID")]
            if not found and "reread" in feeds:
                again = sorted({self.new_plan.tables[s].name for s in self.new_plan.sources_of(n.node) if position.get(s) == "reread"})
                found = [finding("double_count", n, f"keeps its state, but {', '.join(again)} is read again from its start position",
                                 "rows from before the savepoint are counted a second time")]
            self.status[n.id] = "WRONG_STATE" if any(f["kind"] != "unknown" for f in found) else "UNKNOWN" if found else "OK"
            self.unknown += [f for f in found if f["kind"] == "unknown"]
            self.wrong += [f for f in found if f["kind"] != "unknown"]

    def starts_empty(self, n, feeds, position):
        self.status[n.id] = "STARTS_EMPTY"
        if n.is_sink and not n.keyed:
            return  # a sink without open transactions loses nothing
        if feeds & {"kept", "foreign"}:
            window = bool(n.meaning and "window" in n.meaning.kind)
            kept = sorted({self.new_plan.tables[s].name for s in self.new_plan.sources_of(n.node) if position.get(s) in ("kept", "foreign")})
            self.wrong.append(finding(
                "starts_empty", n, f"no saved state fits this operator: {n.computes()}",
                f"it starts empty while {', '.join(kept)} continues after the savepoint, so "
                + ("windows open at that moment miss their earlier rows" if window else "everything from before the savepoint is missing in its results"),
                limited=window))
            return
        blind = self.unknown_starts(n.node, position)
        if blind:
            self.unknown.append(finding("unknown", n, f"starts empty and {', '.join(blind)} has no saved position",
                                        "right only if that source starts from the very beginning of the data"))

    def sink_state(self, o, n):
        a, b = self.old_plan.tables[o.node], self.new_plan.tables[n.node]
        if a.identity == b.identity:
            self.status[n.id] = "OK"
        else:
            self.status[n.id] = "WRONG_STATE"
            self.wrong.append(finding("wrong_meaning", n, f"the sink gets the pending writes of another table. {table_diff(a, b)}",
                                      "data waiting to be committed for the old table is committed by the sink of the new one, or lost"))

    # ---- what is already in the output tables

    def check_sinks(self, position):
        old_sinks = {}
        for i, k in self.old_plan.kinds.items():
            if k == "sink":
                old_sinks.setdefault(self.old_plan.tables[i].identity, []).append(i)
        troubled = {o.node for o in self.new if self.status.get(o.id) in ("WRONG_STATE", "INCOMPATIBLE_STATE", "UNKNOWN")
                    or self.status.get(o.id) == "STARTS_EMPTY" and self.feeds(o.node, position) & {"kept", "foreign"}}
        for i, kind in self.new_plan.kinds.items():
            if kind != "sink":
                continue
            t = self.new_plan.tables[i]
            op = next((o for o in self.new if o.node == i), None)
            feeds = self.feeds(i, position)
            j = self.same_sink(old_sinks.get(t.identity, []), i)
            if j is None:
                if feeds & {"kept", "foreign"}:
                    self.wrong.append(finding("incomplete_output", op, f"{t.name} is a new output table, but its input continues after the savepoint",
                                              "it only receives results produced from now on; everything from before is missing in it"))
                continue
            a, b = self.old_plan.rels[j], self.new_plan.rels[i]
            if "reread" in feeds:
                blind = self.unknown_starts(i, position)
                if not t.primary_key:
                    self.wrong.append(finding("duplicate_output", op, f"{t.name} has no primary key and its input is read again",
                                              "rows written before the savepoint are written a second time"))
                elif a.rows != b.rows and not only_loosened(a.rows, b.rows):
                    self.wrong.append(finding("stale_output", op, f"{t.name}: " + "; ".join(rows_diff(a.rows, b.rows)),
                                              "rows of the old query that the new one no longer produces stay in the table"))
                if blind:
                    self.unknown.append(finding("unknown", op, f"{', '.join(blind)} loses its saved position",
                                                "whether rows are skipped or read again depends on the connector's start setting"))
                continue
            if troubled & (self.new_plan.upstream(i) | {i}):
                continue  # already reported at the cause
            self.changed_output(op, t, a, b, self.old_plan.updating(self.old_plan.inputs[j][0]) or self.new_plan.updating(self.new_plan.inputs[i][0]), i)

    def same_sink(self, candidates, i):
        """Several INSERTs may write one table: take the old one with the same content, else the same position."""
        b = self.new_plan.rels[i]
        for j in candidates:
            if (self.old_plan.rels[j].named, self.old_plan.rels[j].rows) == (b.named, b.rows):
                return j
        ids = {o.id for o in self.new if o.node == i}
        for j in candidates:
            if ids & {o.id for o in self.old if o.node == j}:
                return j
        return candidates[0] if candidates else None

    def changed_output(self, op, t, a, b, updating, i):
        """All state is right, but stateless steps between it and the sink changed."""
        rows = rows_diff(a.rows, b.rows)
        before = next((x.primary_key for k, x in self.old_plan.tables.items() if self.old_plan.kinds[k] == "sink" and x.identity == t.identity), [])
        if before != t.primary_key and updating:
            self.wrong.append(finding("stale_output", op, f"{t.name}: primary key was ({', '.join(before)}), now ({', '.join(t.primary_key)})",
                                      "rows written under the old key are never updated or removed"))
        cols = {k: (a.named.get(k), v) for k, v in b.named.items() if a.named.get(k) != v}
        if rows and updating:
            self.wrong.append(finding("stale_output", op, f"{t.name}: " + "; ".join(rows),
                                      "results already written are not re-checked: rows that no longer qualify stay in the table, and rows "
                                      "that now qualify are missing until their key changes again"))
        elif rows:
            self.old_output.append(f"{t.name}: {'; '.join(rows)}. This holds for new rows only; rows already written stay as they are")
        if not cols:
            return
        text = "; ".join(f"{k} was {human(x) if x else 'not written'}, now {human(y)}" for k, (x, y) in list(cols.items())[:4])
        retracts = "-U" in self.new_plan.changelog.get(self.new_plan.inputs[i][0], []) or "-D" in self.new_plan.changelog.get(self.new_plan.inputs[i][0], [])
        if set(cols) & set(t.primary_key) and updating:
            self.wrong.append(finding("stale_output", op, f"{t.name}: key column {text}", "rows written under the old key are never updated or removed"))
        elif updating and not t.primary_key and retracts and any(x for x, _ in cols.values()):
            self.wrong.append(finding("stale_output", op, f"{t.name}: {text}",
                                      "the table has no primary key; the job takes back old rows by value, and with the new formula they no longer match"))
        else:
            when = "until their key changes again" if updating else "for good"
            self.old_output.append(f"{t.name}: {text}. Rows already written keep the old value {when}")

    def check_settings(self):
        a, b = self.settings
        for k in sorted(set(a) | set(b)):
            if a.get(k) == b.get(k):
                continue
            text = f"setting {k} was {a.get(k, 'not set')}, now {b.get(k, 'not set')}"
            if k == "table.local-time-zone":
                self.unknown.append(finding("unknown", None, text, "it moves window borders and time conversions, which the plan does not show"))
            else:
                self.warnings.append(text)
        for n in self.new:
            o = self.old_by_id.get(n.id)
            if o and o.keyed and n.keyed:
                ttl = [[s.get("ttl") for s in x.plan.nodes[x.node].get("state") or []] for x in (o, n)]
                if ttl[0] != ttl[1]:
                    self.warnings.append(f"{n.name}: state TTL was {', '.join(map(str, ttl[0]))}, now {', '.join(map(str, ttl[1]))}. "
                                         "Flink accepts this; entries that already expired do not come back")

    def check_functions(self):
        shared = sorted(self.old_plan.functions & self.new_plan.functions)
        if shared:
            self.warnings.append(f"user functions {', '.join(shared)}: their code is not compared. If it changed, treat dependent state as wrong")

    # ---- the answer

    def verdicts(self):
        def pick(refused):
            return REFUSE if refused else UNKNOWN if any(f["operator"] is None for f in self.unknown) else \
                WRONG if self.wrong else UNKNOWN if self.unknown else SAFE
        return pick(self.refusals or self.unmapped), pick(self.refusals)

    def operators(self):
        out = []
        for n in self.new:
            o = self.old_by_id.get(n.id)
            out.append({"old_id": o.id if o else None, "new_id": n.id, "name": n.name, "old_name": o.name if o else None,
                        "computes": n.computes(), "computed_before": o.computes() if o else None,
                        "state": sorted(n.states) + ([n.other] if n.other else []), "status": self.status.get(n.id, "NO_STATE")})
        for o in self.old:
            if o.id not in self.new_by_id:
                out.append({"old_id": o.id, "new_id": None, "name": o.name, "old_name": o.name, "computes": None,
                            "computed_before": o.computes(), "state": sorted(o.states) + ([o.other] if o.other else []),
                            "status": "NO_TAKER" if o.stateful else "GONE_NO_STATE"})
        return out


def key(op):
    return (op.facts.get("states") or {}).get("(key)")


def layout(state):
    """Field types of one state in a short form, e.g. map of [STRING] to [BIGINT, STRING]."""
    text = state.get("VALUE_SERIALIZER", "?") if isinstance(state, dict) else str(state)
    text = re.sub(r"NestedSerializersSnapshotDelegate\((\[.*\])\)", r"\1", text)
    while "NestedSerializersSnapshotDelegate(" in text:
        text = text.replace("NestedSerializersSnapshotDelegate(", "(", 1)
    text = re.sub(r"RowData\((\[[^\]]*\])(?:, names\[[^\]]*\])?\)", r"\1", text)
    return text if len(text) < 300 else text[:297] + "..."


def judge(facts, renamed=(), not_renamed=()):
    """Facts from the planner JVM to the report dict. renamed: 'table.old=new', not_renamed: 'table.old' texts."""
    for side in ("old", "new"):
        problem = facts[side].get("error") or facts[side].get("plan_error")
        if problem or not facts[side].get("operators"):
            why = f"Flink could not plan the {side} query: {problem or 'no operators'}"
            return {"verdict": UNKNOWN, "verdict_allow_non_restored": UNKNOWN, "summary": why, "reasons": [], "warnings": [], "operators": []}
    try:
        plain = Check(facts)
        sure, open_ = {}, {}
        for (ident, new), (table, old) in likely_renames(plain.old_plan, plain.new_plan).items():
            if f"{table}.{old}={new}" in renamed:
                sure[(ident, new)] = old
            elif f"{table}.{old}" not in not_renamed:
                open_[(ident, new)] = (table, old)
        unused = [r for r in renamed if r not in {f"{t}.{o}={n}" for (_, n), (t, o) in likely_renames(plain.old_plan, plain.new_plan).items()}]
        c = Check(facts, sure)
        c.run()
        r = report(c)
        if open_ and WRONG in (r["verdict"], r["verdict_allow_non_restored"]) or open_ and r["hidden_until_refusal_is_removed"]:
            d = Check(facts, {**sure, **{k: old for k, (_, old) in open_.items()}})
            d.run()
            r = with_question(r, report(d), {f"{t}.{o}={n}" for (_, n), (t, o) in open_.items()})
        r["warnings"] += [f"--renamed {u} was ignored: no such change of a source column" for u in unused]
        return r
    except Exception as e:  # an unexpected plan must lead to "cannot tell", never to a wrong "safe"
        why = f"the plan holds something this tool does not understand ({type(e).__name__}: {e})"
        return {"verdict": UNKNOWN, "verdict_allow_non_restored": UNKNOWN, "summary": why, "reasons": [], "warnings": [],
                "operators": [], "trace": traceback.format_exc()}


def with_question(r, if_renamed, names):
    """r assumes that replaced columns hold other data, if_renamed that only their names changed."""
    names = sorted(names)
    ask = finding("question", None, f"is this only a new name for the same data: {', '.join(names)}?",
                  "if yes, run again with " + " ".join(f"--renamed {n}" for n in names) + "; if no, results will be silently wrong")
    for mode, why, text in (("verdict", "reasons", "summary"), ("verdict_allow_non_restored", "reasons_allow_non_restored", "summary_allow_non_restored")):
        if r[mode] != WRONG:
            continue
        if if_renamed[mode] == WRONG:      # wrong either way: show what does not depend on the answer
            r[why], r[text] = if_renamed[why], if_renamed[text]
        else:
            r[mode], r[why] = UNKNOWN, [ask]
            r[text] = f"{ask['what_changed'][:1].upper()}{ask['what_changed'][1:]} {ask['effect'][:1].upper()}{ask['effect'][1:]}"
    r["questions"] = names
    r["hidden_until_refusal_is_removed"] = if_renamed["hidden_until_refusal_is_removed"] or r["hidden_until_refusal_is_removed"] and [ask]
    return r


def report(c):
    strict, allow = c.verdicts()
    refused = c.refusals + c.unmapped
    reasons = {REFUSE: refused, WRONG: c.wrong, UNKNOWN: c.unknown, SAFE: []}
    return {"verdict": strict, "verdict_allow_non_restored": allow, "summary": summary(strict, reasons[strict], c.started_over),
            "summary_allow_non_restored": summary(allow, c.refusals if allow == REFUSE else reasons[allow], c.started_over),
            "limited": strict == WRONG and all(f.get("limited") for f in c.wrong),
            "reasons": reasons[strict], "reasons_allow_non_restored": c.refusals if allow == REFUSE else reasons[allow],
            "hidden_until_refusal_is_removed": c.wrong if strict == REFUSE else [],
            "warnings": c.warnings + c.old_output, "differs_from_full_replay": bool(c.old_output or c.wrong), "operators": c.operators()}


def summary(verdict, reasons, started_over=()):
    if verdict == SAFE:
        if started_over:
            return f"Saved state is thrown away and {', '.join(started_over)} is read again from the beginning, which gives the right result."
        return "Every saved state goes to an operator that means the same as before."
    first = reasons[0]
    more = f" (and {len(reasons) - 1} more)" if len(reasons) > 1 else ""
    who = f"{first['operator']}: " if first["operator"] else ""
    return f"{who}{first['what_changed']}. {first['effect'][:1].upper()}{first['effect'][1:]}{more}"


def explain(r):
    out = [f"{r['verdict']}: {r['summary']}", f"with allow-non-restored-state: {r['verdict_allow_non_restored']}"
           + (f": {r['summary_allow_non_restored']}" if r.get("summary_allow_non_restored") else "")]
    for title, key in (("Reasons", "reasons"), ("Would also be wrong if the refusal is worked around", "hidden_until_refusal_is_removed")):
        if r.get(key):
            out.append(f"\n{title}")
            out += [f"  - {f['operator'] or 'job'}: {f['what_changed']}\n    {f['effect']}" for f in r[key]]
    if r["warnings"]:
        out += ["\nNotes"] + [f"  - {w}" for w in r["warnings"]]
    out.append("\nOperators (old ID, new ID, status, what it computes)")
    for o in r["operators"]:
        out.append(f"  {(o['old_id'] or '-')[:8]:8} {(o['new_id'] or '-')[:8]:8} {o['status']:24} {o['name']}: {o['computes'] or o['computed_before']}")
    return "\n".join(out)


def main():
    p = argparse.ArgumentParser(prog="savepoint-check", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--version", action="version", version=f"savepoint-check {__version__}")
    p.add_argument("--old", required=True, metavar="FILE", help="SQL script of the running job")
    p.add_argument("--new", required=True, metavar="FILE", help="changed SQL script")
    p.add_argument("--report", metavar="FILE", help="write the full result as JSON")
    p.add_argument("--flink-home", metavar="DIR", help="unpacked Flink distribution (default: $FLINK_HOME)")
    p.add_argument("--savepoint", help="folder of the savepoint, to check that it really came from the old SQL")
    p.add_argument("--explain", action="store_true", help="print the full reasoning")
    p.add_argument("--jars", help="connector and UDF jars, separated like a class path")
    p.add_argument("--conf", action="append", default=[], metavar="KEY=VALUE", help="Flink setting used by both jobs")
    p.add_argument("--renamed", action="append", default=[], metavar="TABLE.OLD=NEW", help="this source column only got a new name")
    p.add_argument("--not-renamed", action="append", default=[], metavar="TABLE.OLD", help="this source column was replaced by other data")
    a = p.parse_args()
    if a.flink_home:
        os.environ["FLINK_HOME"] = a.flink_home
    try:
        texts = [Path(f).read_text(encoding="utf-8-sig") for f in (a.old, a.new)]
        facts = planner.facts([{"old": texts[0], "new": texts[1], "savepoint": a.savepoint}], dict(c.split("=", 1) for c in a.conf),
                              jars=[j for j in (a.jars or "").split(os.pathsep) if j])[0]
    except (planner.PlannerError, OSError) as e:
        print(f"savepoint-check failed: {e}", file=sys.stderr)
        return 1
    r = {"flink_version": planner.flink_version(), **judge(facts, a.renamed, a.not_renamed)}
    if not r["flink_version"].startswith(tuple(v + "." for v in planner.TESTED)):
        print(f"warning: tested with Flink {', '.join(planner.TESTED)}, not with {r['flink_version']}", file=sys.stderr)
    if a.report:
        out = Path(a.report)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(r, indent=2, ensure_ascii=False), encoding="utf-8")
    text = explain(r) if a.explain else f"{r['verdict']}: {r['summary']}"
    print(text.encode(sys.stdout.encoding or "utf-8", "replace").decode(sys.stdout.encoding or "utf-8"))
    return EXIT[r["verdict"]]


if __name__ == "__main__":
    sys.exit(main())
