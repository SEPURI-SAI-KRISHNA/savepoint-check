"""Works out what each operator of a Flink plan computes, in terms of source tables and columns.

Every output column gets a canonical text such as SUM(orders.amount) and every operator output gets a canonical
description of which rows reach it. Two operators mean the same when these agree, whatever the aliases, column
positions or the order of AND terms in the SQL.
"""
import hashlib
import json
import re
from decimal import Decimal, InvalidOperation

OPS = {"$=$1": "=", "$<>$1": "<>", "$>$1": ">", "$<$1": "<", "$>=$1": ">=", "$<=$1": "<=", "$AND$1": "AND",
       "$OR$1": "OR", "$+$1": "+", "$-$1": "-", "$*$1": "*", "$/$1": "/", "$||$1": "||", "$%$1": "%"}
FLIP = {">": "<", ">=": "<="}
SORTED = {"AND", "OR", "+", "*", "=", "<>"}
SHORT_LOST = "\u2026"


class Unknown(Exception):
    """The plan holds something this module cannot interpret."""


def digest(x):
    return hashlib.sha1(repr(x).encode()).hexdigest()[:8]


def type_text(t):
    if isinstance(t, dict):
        t = json.dumps({k: v for k, v in t.items() if k != "nullable"}, sort_keys=True)
    return re.sub(r"\s+NOT NULL$", "", str(t))


def value_type(t):
    """Type text without the event time marker: casting a rowtime column to its own type changes no value."""
    if isinstance(t, dict) and t.get("kind") == "ROWTIME":
        name = {"TIMESTAMP_WITHOUT_TIME_ZONE": "TIMESTAMP({})", "TIMESTAMP_WITH_LOCAL_TIME_ZONE": "TIMESTAMP({}) WITH LOCAL TIME ZONE"}.get(t.get("type"))
        if name:
            return name.format(t.get("precision", 3))
    return type_text(t)


def nullable(t):
    if isinstance(t, dict):
        return t.get("nullable", True)
    return not str(t).endswith("NOT NULL")


def row_fields(t):
    """[(name, type)] of an outputType, which Flink writes either as text or as an object."""
    if isinstance(t, dict):
        return [(f["name"], f["fieldType"]) for f in t.get("fields", [])]
    s = str(t)
    if not s.startswith("ROW<"):
        raise Unknown(f"row type {s[:60]}")
    body, out, depth, start, quoted = s[4:s.rindex(">")], [], 0, 0, False
    for i, c in enumerate(body + ","):
        if c == "`":
            quoted = not quoted
        elif not quoted and c in "<(":
            depth += 1
        elif not quoted and c in ">)":
            depth -= 1
        elif c == "," and depth == 0 and not quoted:
            part = body[start:i].strip()
            m = re.match(r"`((?:[^`]|``)*)`\s+(.*)$", part, re.S)
            if part and not m:
                raise Unknown(f"row field {part[:60]}")
            if m:
                out.append((m.group(1), m.group(2)))
            start = i + 1
    return out


def rex(r, cols):
    """Canonical text of an expression, with every input reference replaced by its origin."""
    if r is None:
        return "TRUE"
    kind = r.get("kind")
    if kind in ("INPUT_REF", "PATTERN_INPUT_REF"):
        i = r["inputIndex"]
        if i >= len(cols):
            raise Unknown(f"column {i} of {len(cols)}")
        return (r["alpha"] + "." if r.get("alpha") else "") + cols[i]
    if kind == "LITERAL":
        v = r.get("value")
        if v is None:
            return json.dumps(r["sarg"], sort_keys=True) if "sarg" in r else "NULL"  # SEARCH handles its own ranges
        if isinstance(v, bool):
            return str(v).upper()
        t = type_text(r.get("type", ""))
        if re.match(r"(TINYINT|SMALLINT|INT|BIGINT|DECIMAL|FLOAT|DOUBLE)", t):
            try:
                return format(Decimal(str(v)).normalize(), "f")
            except InvalidOperation:
                return str(v)
        if "INTERVAL" in t:
            return f"INTERVAL {v}" + (" ms" if "SECOND" in t or "DAY" in t else " months")
        return "'" + str(v).rstrip() + "'" if "CHAR" in t else f"{t} '{v}'"
    if kind == "CALL":
        args = [rex(o, cols) for o in r.get("operands", [])]
        name = r.get("internalName") or r.get("systemName") or r.get("catalogName") or r.get("class") or r.get("sqlKind") or r.get("name")
        name = str(name)
        op = OPS.get(name)
        if op:
            if op in FLIP and len(args) == 2:
                op, args = FLIP[op], args[::-1]
            if op == "<" and all(re.match(r"(TINYINT|SMALLINT|INT|BIGINT)\b", type_text(o.get("type", ""))) for o in r["operands"]):
                for k, step in ((0, 1), (1, -1)):  # 10 < x is 11 <= x for whole numbers
                    if re.fullmatch(r"-?\d+", args[k]):
                        op, args[k] = "<=", str(int(args[k]) + step)
                        break
            if op in ("AND", "OR"):
                flat = []
                for a, o in zip(args, r["operands"]):
                    inner = o.get("internalName")
                    flat += split_terms(a, op) if OPS.get(inner) == op else [a]
                args = sorted(set(flat))
            elif op in SORTED:
                args = sorted(args)
            if len(args) == 1:
                return f"{op}{args[0]}"
            return "(" + f" {op} ".join(args) + ")"
        text = re.sub(r"^\$|\$\d+$", "", name) if name.startswith("$") else name
        if text in ("CAST", "REINTERPRET", "TRY_CAST"):
            t = type_text(r.get("type", ""))
            src = r["operands"][0]
            return args[0] if value_type(src.get("type", "")) == value_type(r.get("type", "")) else f"{text}({args[0]} AS {short_type(t)})"
        if text == "SEARCH" and "sarg" in r["operands"][1]:
            return ranges(args[0], r["operands"][1])
        if text == "IS TRUE" and not nullable(r["operands"][0].get("type", "")):
            return args[0]
        text = {"IF": "CASE", "IFNULL": "COALESCE"}.get(text, text)  # same meaning, two spellings
        return f"{text}({', '.join(args)})"
    if kind == "FIELD_ACCESS":
        return f"{rex(r['expr'], cols)}.{r['name']}"
    return walk(r, cols)


def ranges(x, literal):
    """Readable form of Calcite's range sets, e.g. x IN (1, 2) or 1 <= x < 5."""
    sarg = literal["sarg"]

    def value(b):
        return rex({"kind": "LITERAL", "value": b["value"], "type": literal.get("type", "")}, [])
    points, spans = [], []
    for g in sarg.get("ranges", []):
        lo, hi = g.get("lower"), g.get("upper")
        if lo and hi and lo == hi:
            points.append(value(lo))
        else:
            left = f"{value(lo)} {'<=' if lo['boundType'] == 'CLOSED' else '<'} " if lo else ""
            right = f" {'<=' if hi['boundType'] == 'CLOSED' else '<'} {value(hi)}" if hi else ""
            spans.append(f"{left}{x}{right}")
    if points:
        spans.append(f"{x} IN ({', '.join(sorted(points))})")
    known = sarg.get("nullAs", "UNKNOWN")
    return "(" + " OR ".join(spans) + (f", null as {known}" if known != "UNKNOWN" else "") + ")"


def split_terms(text, op):
    """Terms of '(a AND b)' as produced by rex; only splits at the outermost level."""
    if not (text.startswith("(") and text.endswith(")")):
        return [text]
    body, out, depth, start, quoted = text[1:-1], [], 0, 0, False
    sep = f" {op} "
    i = 0
    while i < len(body):
        c = body[i]
        if c == "'":
            quoted = not quoted
        elif not quoted and c in "([{":
            depth += 1
        elif not quoted and c in ")]}":
            depth -= 1
            if depth < 0:
                return [text]
        elif depth == 0 and not quoted and body.startswith(sep, i):
            out.append(body[start:i])
            i += len(sep)
            start = i
            continue
        i += 1
    out.append(body[start:])
    return out


def short_type(t):
    return t.replace("VARCHAR(2147483647)", "STRING")


NOISE = {"id", "description", "inputProperties", "outputType", "state", "configuration", "type", "alias", "reference",
         "generateUpdateBefore", "outputRowNumber", "leftInputChangelogMode", "rightInputChangelogMode"}


def walk(x, cols):
    """Canonical text of any other JSON value; expressions inside are resolved."""
    if isinstance(x, dict):
        if x.get("kind") in ("INPUT_REF", "PATTERN_INPUT_REF", "CALL", "LITERAL", "FIELD_ACCESS"):
            return rex(x, cols)
        return "{" + ", ".join(f"{k}: {walk(v, cols)}" for k, v in sorted(x.items()) if k not in NOISE) + "}"
    if isinstance(x, list):
        return "[" + ", ".join(walk(v, cols) for v in x) + "]"
    return str(x)


class Rel:
    """Output of one plan node: the meaning of each column and which rows are in it."""

    def __init__(self, cols, rows, marks=()):
        self.cols = cols          # canonical text per column
        self.rows = rows          # nested tuple, see rows_* below
        self.marks = marks        # watermark definitions the rows passed through

    def ref(self):
        """Short stand-in for the row set inside other texts; equal row sets give equal text."""
        return "{" + digest(self.rows) + "}"


def add_filter(rows, terms):
    terms = [t for t in terms if t != "TRUE"]
    if not terms:
        return rows
    if rows[0] == "filter":
        return ("filter", rows[1], tuple(sorted(set(rows[2]) | set(terms))))
    return ("filter", rows, tuple(sorted(set(terms))))


def human(text):
    """Removes the row set stand-ins from a canonical text."""
    t = re.sub(r"\{[0-9a-f]{8}\}", "", str(text))
    return t if len(t) <= 260 else t[:250] + SHORT_LOST


class State:
    """What one operator keeps. parts maps a label to a canonical value; rows says which rows were fed in."""

    def __init__(self, kind, parts, rows, marks=(), bounds=None):
        self.kind = kind
        self.parts = parts
        self.rows = rows
        self.marks = marks        # only set for operators whose state depends on event time
        self.bounds = bounds      # numbers behind a rank range or time bounds, to tell wider from narrower

    @staticmethod
    def show(label, v):
        if label.endswith("rows"):
            return rows_text(v)
        return human(", ".join(v) if isinstance(v, (list, tuple)) else v)

    def text(self):
        shown = [f"{k} {self.show(k, v)}" for k, v in self.parts.items() if v]
        return f"{self.kind}: " + "; ".join(shown) + (f"; rows: {rows_text(self.rows)}" if self.rows else "")


TABLE_ID_OPTIONS = {"connector", "path", "topic", "topic-pattern", "url", "hostname", "port", "database-name",
                    "schema-name", "table-name", "stream", "stream.arn", "properties.bootstrap.servers", "collection",
                    "index", "format", "value.format", "key.format", "dir", "hosts", "uri", "database"}


class Table:
    def __init__(self, spec):
        t = spec.get("table", {})
        r = t.get("resolvedTable") or {}
        self.name = re.sub(r"`", "", t.get("identifier") or "anonymous").split(".")[-1]
        self.full = t.get("identifier")
        self.options = dict(r.get("options") or {})
        self.schema = r.get("schema") or {}
        self.identity = tuple(sorted((k, v) for k, v in self.options.items() if k in TABLE_ID_OPTIONS)) or (("name", self.full),)
        self.columns = [(c["name"], c.get("dataType")) for c in self.schema.get("columns", [])
                        if c.get("kind", "PHYSICAL").upper() in ("PHYSICAL", "METADATA")]
        self.primary_key = (self.schema.get("primaryKey") or {}).get("columns", [])


class Plan:
    """Meaning of every node of one exec plan (the JSON of Flink's compiled plan)."""

    def __init__(self, plan, changelog=None, known_tables=None, renames=None):
        self.renames = renames or {}     # (table identity, new column) -> old column
        self.nodes = {n["id"]: n for n in plan["nodes"]}
        self.inputs = {i: [] for i in self.nodes}
        for e in plan.get("edges", []):  # the order in the file is the order of the inputs
            self.inputs[e["target"]].append(e["source"])
        self.changelog = {int(k): v.split() for k, v in (changelog or {}).items()}
        self.known = known_tables or {}  # identity -> name used in the other plan
        self.tables = {}
        self.rels = {}
        self.states = {}                 # node id -> {operator role: State}
        self.functions = set()
        self.kinds = {i: re.sub(r"^stream-exec-|_\d+$", "", n["type"]) for i, n in self.nodes.items()}
        text = json.dumps(plan)
        self.functions |= set(re.findall(r'"catalogName": "([^"]+)"', text)) | set(re.findall(r'"class": "([^"]+)"', text))
        for i in self.nodes:
            self.rel(i)

    # ---------------------------------------------------------------- helpers

    def updating(self, i):
        return any(k in ("+U", "-U", "-D") for k in self.changelog.get(i, []))

    def table_label(self, t):
        name = self.known.get(t.identity)
        if name:
            return name
        if t.name in self.known.values():
            return f"{t.name}@{digest(t.identity)}"  # same name in the other query, but other data
        return t.name

    def sources_of(self, i):
        out, todo, seen = set(), [i], set()
        while todo:
            n = todo.pop()
            if n not in seen:
                seen.add(n)
                if not self.inputs[n]:
                    out.add(n)
                todo += self.inputs[n]
        return out

    def upstream(self, i):
        out, todo = set(), list(self.inputs[i])
        while todo:
            n = todo.pop()
            if n not in out:
                out.add(n)
                todo += self.inputs[n]
        return out

    def rel(self, i):
        if i not in self.rels:
            ins = [self.rel(j) for j in self.inputs[i]]
            n = self.nodes[i]
            method = getattr(self, "on_" + self.kinds[i].replace("-", "_"), self.on_other)
            self.rels[i] = method(i, n, ins)
        return self.rels[i]

    def keep(self, i, state, role="main"):
        self.states.setdefault(i, {})[role] = state

    # ---------------------------------------------------------------- no state

    def on_table_source_scan(self, i, n, ins):
        spec = n["scanTableSource"]
        t = self.tables[i] = Table(spec)
        label = self.table_label(t)
        rows = ("table", label)
        names = [c for c, _ in row_fields(n["outputType"])]
        terms, extra = [], []
        meta = {}
        for a in spec.get("abilities") or []:
            k = a["type"]
            if k == "FilterPushDown":
                base = self.before_filter(spec, t)
                for p in a.get("predicates", []):
                    terms += split_terms(rex(p, base), "AND")
            elif k == "WatermarkPushDown":
                extra.append(("watermark", walk(a.get("watermarkExpr"), [f"{label}.{self.source_column(t, c)}" for c in names])))
            elif k == "ReadingMetadata":
                keys = a.get("metadataKeys") or []
                meta = dict(zip(names[len(names) - len(keys):], keys))
            elif k not in ("ProjectPushDown",):
                rows = ("pushed", k, walk(a, names), rows)
        cols = [f"{label}.{'metadata ' + meta[c] if c in meta else self.source_column(t, c)}" for c in names]
        return Rel(cols, add_filter(rows, terms), tuple(extra))

    def before_filter(self, spec, t):
        # Filters are pushed before projections, so their column numbers refer to the physical columns.
        return [f"{self.table_label(t)}.{self.source_column(t, c)}" for c, _ in t.columns]

    def source_column(self, t, name):
        return self.renames.get((t.identity, name), name)

    on_legacy_table_source_scan = on_table_source_scan

    def on_values(self, i, n, ins):
        names = [c for c, _ in row_fields(n["outputType"])]
        rows = ("values", walk(n.get("tuples"), []))
        return Rel([f"values{digest(rows)}.{k}" for k in range(len(names))], rows)

    def on_calc(self, i, n, ins):
        r = ins[0]
        cond = n.get("condition")
        rows = add_filter(r.rows, split_terms(rex(cond, r.cols), "AND")) if cond else r.rows
        return Rel([rex(p, r.cols) for p in n["projection"]], rows, r.marks)

    on_async_calc = on_python_calc = on_python_async_calc = on_calc

    def on_exchange(self, i, n, ins):
        return ins[0]

    on_mini_batch_assigner = on_drop_update_before = on_exchange

    def on_watermark_assigner(self, i, n, ins):
        r = ins[0]
        mark = (r.cols[n["rowtimeFieldIndex"]], rex(n["watermarkExpr"], r.cols))
        return Rel(r.cols, r.rows, r.marks + (mark,))

    def on_union(self, i, n, ins):
        order = sorted(ins, key=lambda r: (repr(r.rows), r.cols))
        cols = []
        for k in range(len(ins[0].cols)):
            parts = [r.cols[k] + r.ref() for r in order]
            cols.append(parts[0] if len(set(parts)) == 1 else "UNION(" + " | ".join(parts) + ")")
        return Rel(cols, ("union",) + tuple(r.rows for r in order), tuple(sorted({m for r in ins for m in r.marks})))

    def on_expand(self, i, n, ins):
        r = ins[0]
        rows = [[rex(p, r.cols) for p in one] for one in n["projects"]]
        cols = ["EXPAND(" + " | ".join(c) + ")" if len(set(c)) > 1 else c[0] for c in zip(*rows)]
        return Rel(cols, ("expand", len(rows), r.rows), r.marks)

    def on_correlate(self, i, n, ins):
        r = ins[0]
        call = rex(n.get("functionCall"), r.cols)
        extra = [f"{call}.{k}" for k in range(len(row_fields(n["outputType"])) - len(r.cols))]
        cond = rex(n.get("condition"), r.cols + extra)
        return Rel(r.cols + extra, ("correlate", str(n.get("joinType")), call, cond, r.rows), r.marks)

    on_async_correlate = on_python_correlate = on_correlate

    def on_lookup_join(self, i, n, ins):
        r = ins[0]
        spec = n.get("temporalTable") or {}
        source = spec.get("lookupTableSource") or spec
        t = Table(source) if "table" in source else None
        what = self.table_label(t) if t else digest(walk(spec, []))
        names = [c for c, _ in row_fields(n["outputType"])]
        extra = [f"LOOKUP {what}.{c}" for c in names[len(r.cols):]]
        rest = walk({k: v for k, v in n.items() if k not in NOISE | {"temporalTable"}}, r.cols + extra)
        left = r.cols if len(names) >= len(r.cols) else r.cols[:len(names)]
        rel = Rel(left + extra, ("lookup", what, rest, r.rows), r.marks)
        self.keep(i, State("lookup join", {"looked-up rows of": what, "lookup": rest, "stored columns": r.cols}, r.rows), "LookupJoin")
        return rel

    # ---------------------------------------------------------------- aggregates

    def calls(self, n, cols, key="aggCalls"):
        types = [t for _, t in row_fields(n["localAggInputRowType"])] if n.get("localAggInputRowType") else None
        out = []
        for c in n.get(key) or []:
            name = c.get("internalName") or c.get("systemName") or c.get("catalogName") or c.get("class") or c["name"]
            name = re.sub(r"^\$|\$\d+$", "", name) if name.startswith("$") else name
            args = [cols[a] for a in c.get("argList", [])]
            if name == "COUNT" and args and not c.get("distinct") and types and not nullable(types[c["argList"][0]]):
                args = []
            text = f"{name}({'DISTINCT ' if c.get('distinct') else ''}{', '.join(args) or '*'})"
            if c.get("filterArg", -1) >= 0:
                # Rows where the condition is unknown are skipped either way, so IS TRUE adds nothing.
                text += " FILTER (WHERE " + re.sub(r"^IS TRUE\((.*)\)$", r"\1", cols[c["filterArg"]]) + ")"
            for flag in ("approximate", "ignoreNulls"):
                if c.get(flag):
                    text += f" {flag}"
            out.append(text)
        return out

    def with_types(self, n, source):
        """Gives calls() the input types, so that COUNT(x) on a NOT NULL column equals COUNT(*)."""
        return n if n.get("localAggInputRowType") else {**n, "localAggInputRowType": self.nodes[source]["outputType"]}

    def group(self, i, n, r, keys, calls, window=None, props=(), count_retract=False):
        parts = {"grouped by": keys, "computes": calls}
        if window:
            parts["window"] = window
        distinct = [c for c in calls if "(DISTINCT" in c]
        if distinct:
            parts["distinct bookkeeping"] = "with retractions" if n.get("needRetraction") else "append only"
        self.keep(i, State("window aggregate" if window else "aggregate", parts, r.rows, r.marks if window else ()))
        by = f" per ({', '.join(keys)}{', ' + window if window else ''}){r.ref()}"
        rows = ("windows" if window else "groups", tuple(keys), window or "", r.rows)
        return Rel(keys + [c + by for c in calls] + [f"{p} of {window}" for p in props], rows, r.marks)

    def on_group_aggregate(self, i, n, ins):
        r = ins[0]
        return self.group(i, n, r, [r.cols[g] for g in n["grouping"]], self.calls(self.with_types(n, self.inputs[i][0]), r.cols))

    def on_local_group_aggregate(self, i, n, ins):
        r = ins[0]
        keys = [r.cols[g] for g in n["grouping"]]
        width = len(row_fields(n["outputType"])) - len(keys)
        out = Rel(keys + [f"partial {k}" for k in range(width)], r.rows, r.marks)
        out.local = r
        return out

    on_local_window_aggregate = on_local_group_aggregate

    def local_input(self, i):
        """Input of the matching local aggregate, which the global one's column numbers refer to."""
        j = self.inputs[i][0]
        while self.kinds[j] in ("exchange", "union"):
            j = self.inputs[j][0]
        local = getattr(self.rels[j], "local", None)
        if local is None:
            raise Unknown("a global aggregate without its local aggregate")
        return j, local

    def on_global_group_aggregate(self, i, n, ins):
        j, local = self.local_input(i)
        return self.group(i, n, Rel(local.cols, ins[0].rows, local.marks), [ins[0].cols[g] for g in n["grouping"]],
                          self.calls(n, local.cols))

    def on_incremental_group_aggregate(self, i, n, ins):
        out = self.on_other(i, n, ins)
        out.local = getattr(ins[0], "local", None)
        return out

    def windowing(self, w, cols, time=None):
        spec = {k: v for k, v in (w.get("window") or {}).items() if k != "partition_key_indices"}
        parts = [str(spec.pop("type", "Window"))] + [f"{k} {v}" for k, v in sorted(spec.items())]
        if "timeAttributeIndex" in w:
            time = cols[w["timeAttributeIndex"]]
        elif "windowStart" in w:
            time = f"{cols[w['windowStart']]}, {cols[w['windowEnd']]}"
        elif "windowEnd" in w:
            time = cols[w["windowEnd"]]
        parts.append(f"on {time}")
        parts.append("event time" if w.get("isRowtime") else "processing time")
        return " ".join(parts)

    def window_props(self, n):
        return [p["property"]["kind"] for p in n.get("namedWindowProperties") or []]

    def on_window_aggregate(self, i, n, ins):
        r = ins[0]
        return self.group(i, n, r, [r.cols[g] for g in n["grouping"]], self.calls(self.with_types(n, self.inputs[i][0]), r.cols),
                          self.windowing(n["windowing"], r.cols), self.window_props(n))

    def on_global_window_aggregate(self, i, n, ins):
        j, local = self.local_input(i)
        w = self.windowing({**n["windowing"], **{k: v for k, v in self.nodes[j]["windowing"].items()
                                                 if k in ("timeAttributeIndex", "windowStart", "windowEnd")}}, local.cols)
        return self.group(i, n, Rel(local.cols, ins[0].rows, local.marks), [ins[0].cols[g] for g in n["grouping"]],
                          self.calls(n, local.cols), w, self.window_props(n))

    def on_group_window_aggregate(self, i, n, ins):
        r = ins[0]
        w = dict(n["window"])
        f = w.pop("timeField", None) or {}
        w.pop("alias", None)
        w.pop("isTimeWindow", None)
        text = " ".join([str(w.pop("kind", "window"))] + [f"{k} {walk(v, r.cols)}" for k, v in sorted(w.items())])
        # fieldIndex counts the columns of the time attribute's input, which is this node's input.
        names = [c for c, _ in row_fields(self.nodes[self.inputs[i][0]]["outputType"])]
        name = f.get("fieldName")
        text += f" on {r.cols[names.index(name)] if name in names else name}"
        return self.group(i, n, r, [r.cols[g] for g in n["grouping"]], self.calls(self.with_types(n, self.inputs[i][0]), r.cols),
                          text, self.window_props(n))

    def on_window_table_function(self, i, n, ins):
        r = ins[0]
        w = self.windowing(n["windowing"], r.cols)
        extra = [f"{p} of {w}" for p in ("WindowStart", "WindowEnd", "WindowTime")]
        if "Session" in w:
            self.keep(i, State("session window", {"window": w, "stored columns": r.cols}, r.rows, r.marks))
        return Rel(r.cols + extra, ("windowed", w, r.rows), r.marks)

    def order(self, spec, cols):
        return [f"{cols[f['index']]} {'ASC' if f['isAscending'] else 'DESC'}" + (" NULLS LAST" if f["nullIsLast"] == f["isAscending"] else "")
                for f in (spec or {}).get("fields", [])]

    def on_over_aggregate(self, i, n, ins):
        r = ins[0]
        s = n["overSpec"]
        constants = [rex(c, r.cols) for c in s.get("constants") or []]
        cols = r.cols + constants
        keys = [r.cols[k] for k in s["partition"]["fields"]]
        frames, calls = [], []
        for g in s["groups"]:
            def bound(b):
                k = b.get("kind", "")
                return walk(b.get("offset"), cols) + (" PRECEDING" if b.get("isPreceding") else " FOLLOWING") if "offset" in b else \
                    k + ("" if b.get("isPreceding") is None else " PRECEDING" if b["isPreceding"] else " FOLLOWING")
            frame = f"{'ROWS' if g['isRows'] else 'RANGE'} {bound(g['lowerBound'])} TO {bound(g['upperBound'])}"
            frames.append(f"{', '.join(self.order(g['orderBy'], r.cols))} {frame}")
            calls += self.calls(self.with_types(g, self.inputs[i][0]), cols)
        parts = {"partitioned by": keys, "ordered by and frame": frames, "computes": calls}
        types = [t for _, t in row_fields(self.nodes[self.inputs[i][0]]["outputType"])]
        by_arrival = any("PROCTIME" in str(types[f["index"]]) for g in s["groups"] for f in g["orderBy"]["fields"])
        if not (by_arrival and "UNBOUNDED" in str(frames)):  # that variant keeps only the running values
            parts["stored columns"] = r.cols
        self.keep(i, State("OVER aggregate", parts, r.rows, r.marks))
        by = f" over ({', '.join(keys)}; {'; '.join(frames)}){r.ref()}"
        return Rel(r.cols + [c + by for c in calls], r.rows, r.marks)

    # ---------------------------------------------------------------- joins

    def join_parts(self, spec, l, r):
        lk, rk = [l.cols[k] for k in spec["leftKeys"]], [r.cols[k] for k in spec["rightKeys"]]
        cond = rex(spec.get("nonEquiCondition"), l.cols + r.cols)
        return lk, rk, cond, spec["joinType"]

    def join_rel(self, tag, i, l, r, lk, rk, cond, kind, more=""):
        cols = l.cols if kind in ("SEMI", "ANTI") else l.cols + r.cols
        pairs = tuple(f"{a} = {b}" for a, b in zip(lk, rk))
        return Rel(list(cols), (tag, kind, pairs, cond, more, l.rows, r.rows), tuple(sorted(set(l.marks + r.marks))))

    @staticmethod
    def unique_key(keys, join_keys, cols):
        """The key under which a join files the rows of one side: JoinUtil.getSmallestKey and friends."""
        if not keys:
            return "none"
        inside = [k for k in keys if set(k) <= set(join_keys)]
        best = inside[0] if inside else min(keys, key=len)
        return ("inside join key: " if inside else "") + ", ".join(cols[c] for c in best)

    def on_join(self, i, n, ins):
        l, r = ins
        spec = n["joinSpec"]
        lk, rk, cond, kind = self.join_parts(spec, l, r)
        parts = {"join type": kind, "left key": lk, "right key": rk, "left columns": l.cols, "right columns": r.cols,
                 "left row identity": self.unique_key(n.get("leftUpsertKeys"), spec["leftKeys"], l.cols),
                 "right row identity": self.unique_key(n.get("rightUpsertKeys"), spec["rightKeys"], r.cols),
                 "left rows": l.rows, "right rows": r.rows}
        if kind != "INNER":
            parts["match counts for condition"] = cond
        self.keep(i, State("join", parts, None))
        return self.join_rel("join", i, l, r, lk, rk, cond, kind)

    def on_interval_join(self, i, n, ins):
        l, r = ins
        s = n["intervalJoinSpec"]
        lk, rk, cond, kind = self.join_parts(s["joinSpec"], l, r)
        b = s["windowBounds"]
        bounds = (f"{l.cols[b['leftTimeIndex']]} between {r.cols[b['rightTimeIndex']]} + {b['leftLowerBound']} ms "
                  f"and {r.cols[b['rightTimeIndex']]} + {b['leftUpperBound']} ms")
        parts = {"join type": kind, "left key": lk, "right key": rk, "time bounds": bounds, "left columns": l.cols,
                 "right columns": r.cols, "left rows": l.rows, "right rows": r.rows}
        if kind != "INNER":
            parts["match counts for condition"] = cond
        self.keep(i, State("interval join", parts, None, l.marks + r.marks, (b["leftLowerBound"], b["leftUpperBound"])))
        return self.join_rel("interval join", i, l, r, lk, rk, cond, kind, bounds)

    def on_temporal_join(self, i, n, ins):
        l, r = ins
        lk, rk, cond, kind = self.join_parts(n["joinSpec"], l, r)
        time = f"{l.cols[n['leftTimeAttributeIndex']]}" if n.get("leftTimeAttributeIndex", -1) >= 0 else "processing time"
        if n.get("rightTimeAttributeIndex", -1) >= 0:
            time += f" as of {r.cols[n['rightTimeAttributeIndex']]}"
        self.keep(i, State("temporal join", {"left key": lk, "right key": rk, "time": time, "left columns": l.cols,
                                             "right columns": r.cols, "left rows": l.rows, "right rows": r.rows},
                           None, l.marks + r.marks))
        return self.join_rel("temporal join", i, l, r, lk, rk, cond, kind, time)

    def on_window_join(self, i, n, ins):
        l, r = ins
        lk, rk, cond, kind = self.join_parts(n["joinSpec"], l, r)
        w = self.windowing(n["leftWindowing"], l.cols) + " / " + self.windowing(n["rightWindowing"], r.cols)
        self.keep(i, State("window join", {"join type": kind, "left key": lk, "right key": rk, "window": w,
                                           "left columns": l.cols, "right columns": r.cols, "left rows": l.rows,
                                           "right rows": r.rows}, None, l.marks + r.marks))
        return self.join_rel("window join", i, l, r, lk, rk, cond, kind, w)

    # ---------------------------------------------------------------- top-n, deduplication

    def range_text(self, g, cols):
        return f"{g.get('start')} to {g.get('end')}" if g.get("type") == "Constant" else walk(g, cols)

    def ranked(self, i, n, r, keys, order, kind, window=None):
        rng = self.range_text(n["rankRange"], r.cols)
        strategy = n.get("rankStrategy") or {}
        parts = {"partitioned by": keys, "ordered by": order, "keeps ranks": rng, "stored columns": r.cols}
        if strategy:
            parts["strategy"] = strategy.get("type", "") + " ".join([""] + [r.cols[k] for k in strategy.get("primaryKeys", [])])
        if window:
            parts["window"] = window
        g = n["rankRange"]
        self.keep(i, State(kind, parts, r.rows, r.marks if window else (), (g["start"], g["end"]) if g.get("type") == "Constant" else None))
        extra = [f"ROW_NUMBER per ({', '.join(keys)}) by ({', '.join(order)}){r.ref()}"] if n.get("outputRowNumber") else []
        return Rel(r.cols + extra, ("top", tuple(keys), tuple(order), rng, window or "", r.rows), r.marks)

    def on_rank(self, i, n, ins):
        r = ins[0]
        return self.ranked(i, n, r, [r.cols[k] for k in n["partition"]["fields"]], self.order(n["orderBy"], r.cols), "top-N")

    on_sort_limit = on_rank

    def on_limit(self, i, n, ins):
        r = ins[0]
        return self.ranked(i, n, r, [], ["arrival"], "limit")

    def on_window_rank(self, i, n, ins):
        r = ins[0]
        return self.ranked(i, n, r, [r.cols[k] for k in n["partitionSpec"]["fields"]], self.order(n["sortSpec"], r.cols),
                           "window top-N", self.windowing(n["windowing"], r.cols))

    def on_deduplicate(self, i, n, ins):
        r = ins[0]
        keys = [r.cols[k] for k in n["uniqueKeys"]]
        event = bool(n.get("isRowtime"))
        time = "event time" if event else "processing time"
        if event:
            fields = row_fields(self.nodes[self.inputs[i][0]]["outputType"])
            at = [k for k, (_, t) in enumerate(fields) if isinstance(t, dict) and t.get("kind") == "ROWTIME"]
            time = r.cols[at[0]] if at else time
        keep = f"{'last' if n.get('keepLastRow') else 'first'} row by {time}"
        parts = {"one row per": keys, "keeps": keep}
        if event or n.get("keepLastRow"):
            parts["stored columns"] = r.cols
        self.keep(i, State("deduplicate", parts, r.rows))
        return Rel(r.cols, ("dedup", tuple(keys), keep, r.rows), r.marks)

    def on_window_deduplicate(self, i, n, ins):
        r = ins[0]
        keys = [r.cols[k] for k in n["partitionKeys"]]
        w = self.windowing(n["windowing"], r.cols)
        keep = f"{'last' if n.get('keepLastRow') else 'first'} row by {r.cols[n['orderKey']]}"
        self.keep(i, State("window deduplicate", {"one row per": keys, "keeps": keep, "window": w, "stored columns": r.cols}, r.rows, r.marks))
        return Rel(r.cols, ("dedup", tuple(keys) + (w,), keep, r.rows), r.marks)

    def on_changelog_normalize(self, i, n, ins):
        r = ins[0]
        keys = [r.cols[k] for k in n["uniqueKeys"]]
        terms = split_terms(rex(n.get("filterCondition"), r.cols), "AND") if n.get("filterCondition") else []
        self.keep(i, State("last row per key", {"one row per": keys, "stored columns": r.cols}, add_filter(r.rows, terms)))
        return Rel(r.cols, add_filter(("latest", tuple(keys), r.rows), terms), r.marks)

    # ---------------------------------------------------------------- patterns, sinks and the rest

    def on_match(self, i, n, ins):
        r = ins[0]
        m = n["matchSpec"]
        keys = [r.cols[k] for k in m["partition"]["fields"]]
        rule = walk({k: m.get(k) for k in ("pattern", "after", "subsets", "allRows", "interval")}, r.cols)
        steps = [f"{k} as {rex(v, r.cols)}" for k, v in sorted((m.get("patternDefinitions") or {}).items())]
        # Measures are computed when a match completes, so they are output, not state.
        parts = {"partitioned by": keys, "ordered by": self.order(m.get("orderBy"), r.cols), "pattern": rule,
                 "pattern steps": steps, "stored columns": r.cols}
        self.keep(i, State("pattern matching", parts, r.rows, r.marks))
        by = "{" + digest((parts, r.rows)) + "}"
        out = {k: rex(v, r.cols) + by for k, v in (m.get("measures") or {}).items()}
        names = [c for c, _ in row_fields(n["outputType"])]
        inputs = dict(zip([c for c, _ in row_fields(self.nodes[self.inputs[i][0]]["outputType"])], r.cols))
        return Rel([out.get(c) or inputs.get(c, c) for c in names], ("matches", tuple(keys), rule, tuple(steps), r.rows), r.marks)

    def on_sink(self, i, n, ins):
        r = ins[0]
        t = self.tables[i] = Table(n["dynamicTableSink"])
        names = [c for c, _ in t.columns] or [str(k) for k in range(len(r.cols))]
        out = Rel(r.cols, r.rows, r.marks)
        out.named = dict(zip(names, r.cols))
        key = [f"{k}: {out.named.get(k)}" for k in t.primary_key]
        self.keep(i, State("sink table buffer", {"primary key": key, "stored columns": [f"{a}: {b}" for a, b in out.named.items()],
                                                 "upsert key": [r.cols[k] for k in n.get("inputUpsertKey") or []]}, r.rows), "SinkMaterializer")
        self.keep(i, State("sink", {"writes to": repr(t.identity)}, None), "sink")
        return out

    def on_other(self, i, n, ins):
        """Unknown node kind: everything in it counts, so any difference is reported."""
        cols = [c for r in ins for c in r.cols]
        raw = walk({k: v for k, v in n.items() if k not in NOISE}, cols)
        parts = {"definition": raw + " raw " + digest(json.dumps({k: v for k, v in n.items() if k not in NOISE}, sort_keys=True))}
        for k, r in enumerate(ins):
            parts[f"input {k + 1} columns"] = r.cols
            parts[f"input {k + 1} rows"] = r.rows
        marks = tuple(sorted({m for r in ins for m in r.marks}))
        self.keep(i, State(self.kinds[i], parts, None, marks))
        me = digest(repr(parts))
        names = [c for c, _ in row_fields(n["outputType"])]
        return Rel([f"{self.kinds[i]}#{me}.{k}" for k in range(len(names))], (self.kinds[i], me) + tuple(r.rows for r in ins), marks)


# -------------------------------------------------------------------- comparing row sets

def rows_text(rows, depth=0):
    if not isinstance(rows, tuple) or not rows:
        return str(rows)
    t = rows[0]
    if depth > 4:
        return SHORT_LOST
    if t == "table":
        return rows[1]
    if t == "filter":
        return f"{rows_text(rows[1], depth + 1)} where {human(' AND '.join(rows[2]))}"
    if t == "union":
        return "union of (" + "; ".join(rows_text(r, depth + 1) for r in rows[1:]) + ")"
    if t.endswith("join"):
        return f"({rows_text(rows[5], depth + 1)} {rows[1]} {t} {rows_text(rows[6], depth + 1)} on {human(' AND '.join(rows[2]))})"
    if t in ("groups", "windows"):
        return f"groups by ({human(', '.join(rows[1]))}) of {rows_text(rows[3], depth + 1)}"
    if t == "top":
        return f"top {rows[3]} per ({human(', '.join(rows[1]))}) of {rows_text(rows[5], depth + 1)}"
    if t in ("dedup", "latest"):
        return f"one row per ({human(', '.join(rows[1]))}) of {rows_text(rows[-1], depth + 1)}"
    return f"{t} of " + "; ".join(rows_text(r, depth + 1) for r in rows[1:] if isinstance(r, tuple))


def rows_diff(a, b):
    """Short sentences saying how row set b (new) differs from a (old)."""
    if a == b:
        return []
    fa, fb = (a[2], a[1]) if a[0] == "filter" else ((), a), (b[2], b[1]) if b[0] == "filter" else ((), b)
    if a[0] == "filter" or b[0] == "filter":
        out = []
        gone, new = sorted(set(fa[0]) - set(fb[0])), sorted(set(fb[0]) - set(fa[0]))
        if gone and new:
            out.append(f"filter changed from {human(' AND '.join(gone))} to {human(' AND '.join(new))}")
        elif new:
            out.append(f"filter added: {human(' AND '.join(new))}")
        elif gone:
            out.append(f"filter removed: {human(' AND '.join(gone))}")
        return out + rows_diff(fa[1], fb[1])
    if a[0] != b[0]:
        return [f"rows come from {rows_text(b)} instead of {rows_text(a)}"]
    if a[0] == "table":
        return [f"reads table {b[1]} instead of {a[1]}"]
    if a[0] == "union":
        out = [f"no longer reads {rows_text(r)}" for r in a[1:] if r not in b[1:]]
        return out + [f"now also reads {rows_text(r)}" for r in b[1:] if r not in a[1:]]
    out = []
    names = {"join": ["", "join type", "join keys", "join condition", "bounds"], "groups": ["", "grouping", ""],
             "windows": ["", "grouping", "window"], "top": ["", "partition", "order", "rank range", "window"],
             "dedup": ["", "key", "kept row"], "latest": ["", "key"], "windowed": ["", "window"]}
    names = names.get(a[0] if not a[0].endswith("join") else "join", [])
    for k, (x, y) in enumerate(zip(a[1:], b[1:]), 1):
        if x == y:
            continue
        if isinstance(x, tuple) and isinstance(y, tuple) and x and y and k >= len(names):
            out += rows_diff(x, y)
        else:
            label = names[k] if k < len(names) and names[k] else f"{a[0]} detail"
            show = lambda v: human(", ".join(map(str, v)) if isinstance(v, tuple) else v)
            out.append(f"{label} changed from {show(x)} to {show(y)}")
    return out or [f"{a[0]} differs"]


COMPARE = re.compile(r"^\((.+) (<=|<|=) (-?[\d.]+)\)$|^\((-?[\d.]+) (<=|<) (.+)\)$")


def implied(term, by):
    """True when every row that passes 'by' also passes 'term'. Only simple comparisons with a number."""
    if term == by:
        return True
    a, b = COMPARE.match(term), COMPARE.match(by)
    if not a or not b:
        return False
    def norm(m):
        return (m.group(1), "upper", Decimal(m.group(3)), m.group(2) == "<=") if m.group(1) else \
            (m.group(6), "lower", Decimal(m.group(4)), m.group(5) == "<=")
    if "=" in (a.group(2), b.group(2)):
        return False
    (x, s, v, eq), (y, t, w, eq2) = norm(a), norm(b)
    if x != y or s != t:
        return False
    return (v > w if s == "upper" else v < w) or (v == w and (eq or not eq2))


def only_loosened(a, b):
    """True when row set b (new) certainly still has every row, or every key, that a (old) had."""
    if a == b:
        return True
    if b[0] == "union" and a[0] != "union":
        return any(only_loosened(a, r) for r in b[1:])
    if a[0] == b[0] == "union":
        return all(any(only_loosened(r, q) for q in b[1:]) for r in a[1:])
    if a[0] == b[0] and a[0] in ("groups", "dedup", "latest") and a[1:-1] == b[1:-1]:
        return only_loosened(a[-1], b[-1])
    if "filter" not in (a[0], b[0]):
        return False
    base_a, base_b = a[1] if a[0] == "filter" else a, b[1] if b[0] == "filter" else b
    fa, fb = a[2] if a[0] == "filter" else (), b[2] if b[0] == "filter" else ()
    return only_loosened(base_a, base_b) and all(any(implied(t, u) for u in fa) for t in fb)
