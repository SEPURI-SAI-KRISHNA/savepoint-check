"""Runs the Java part: plans both queries with Flink's own planner and returns the facts as a dict."""
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent

# Used unless --conf says otherwise. Most are Flink's defaults; the tool plans a streaming job and never starts it.
SETTINGS = {
    "execution.runtime-mode": "STREAMING",
    "parallelism.default": "1",
    "table.local-time-zone": "UTC",
    "pipeline.auto-watermark-interval": "0 ms",
    "table.exec.mini-batch.enabled": "false",
    "table.exec.state.ttl": "0 ms",
    "table.exec.uid.generation": "PLAN_ONLY",
    "table.optimizer.agg-phase-strategy": "AUTO",
    "state.backend.type": "hashmap",
    "execution.checkpointing.mode": "EXACTLY_ONCE",
    "execution.checkpointing.interval": "1 h",
    "restart-strategy.type": "disable",
}


TESTED = ("1.20", "2.2", "2.4")


class PlannerError(Exception):
    pass


def flink_home():
    home = os.environ.get("FLINK_HOME")
    if not home:
        raise PlannerError("set FLINK_HOME (or use --flink-home) to an unpacked Flink distribution")
    if not list((Path(home) / "lib").glob("flink-dist-*.jar")):
        raise PlannerError(f"no Flink distribution in {home}: lib/flink-dist-*.jar not found")
    return Path(home).resolve()


def flink_version():
    return re.search(r"flink-dist-(.+)\.jar", next((flink_home() / "lib").glob("flink-dist-*.jar")).name).group(1)


def exe(name):
    home = os.environ.get("JAVA_HOME")
    path = Path(home) / "bin" / (name + (".exe" if os.name == "nt" else "")) if home else shutil.which(name)
    if not path or not Path(path).exists():
        raise PlannerError(f"{name} not found: install a JDK 17 and set JAVA_HOME")
    return str(path)


def flink_jars():
    """Flink's lib folder, with the open planner jar in place of the planner loader that hides its classes."""
    home = flink_home()
    planner = sorted((home / "opt").glob("flink-table-planner_*.jar"))
    if not planner:
        raise PlannerError(f"flink-table-planner jar not found in {home / 'opt'}")
    return [str(j) for j in [*planner, *sorted((home / "lib").glob("*.jar"))] if "planner-loader" not in j.name]


def java_opts():
    for line in (flink_home() / "conf" / "config.yaml").read_text(encoding="utf-8").splitlines():
        if line.strip().startswith("all: --add-exports"):
            return [o for o in line.split("all:", 1)[1].split() if not o.startswith("--sun-misc-unsafe")]
    return []


def env():
    e = dict(os.environ)
    e.pop("JAVA_TOOL_OPTIONS", None)
    e["FLINK_CONF_DIR"] = str(flink_home() / "conf")
    return e


def cache():
    base = os.environ.get("SAVEPOINT_CHECK_CACHE")
    if not base:
        base = Path(os.environ.get("LOCALAPPDATA") or os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "savepoint-check"
    return Path(base).resolve()


def compiled(source_dir):
    """Compiles the Java files once per source text and Flink distribution. Several processes may do so at the same time."""
    sources = sorted(Path(source_dir).rglob("*.java"))
    key = hashlib.sha256("\0".join([str(flink_home()), *(s.read_text(encoding="utf-8") for s in sources)]).encode()).hexdigest()[:16]
    target = cache() / f"classes-{key}"
    if target.is_dir():
        return str(target)
    cache().mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="build-", dir=cache()))
    try:
        cp = os.pathsep.join(flink_jars()).replace("\\", "/")
        names = "\n".join(f'"{s.as_posix()}"' for s in sources)
        (work / "javac.args").write_text(f'-nowarn -encoding UTF-8 --release 17 -proc:none -cp "{cp}" -d "{(work / "out").as_posix()}"\n{names}', encoding="utf-8")
        r = subprocess.run([exe("javac"), "-J-Xmx512m", f"@{work / 'javac.args'}"], capture_output=True, text=True, env=env())
        if r.returncode:
            raise PlannerError("the Java part does not compile against this Flink version\n" + r.stderr[-6000:])
        try:
            (work / "out").rename(target)
        except OSError:
            if not target.is_dir():  # otherwise another process was faster
                raise
        return str(target)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def without_comments(sql):
    """Hints such as /*+ STATE_TTL(...) */ are not comments and stay."""
    return re.sub(r"('(?:[^']|'')*'|`[^`]*`)|--[^\n]*|/\*(?!\+).*?\*/", lambda m: m.group(1) or " ", sql, flags=re.S)


def session_settings(sql):
    return dict(re.findall(r"^\s*SET\s+'([^']+)'\s*=\s*'([^']*)'", without_comments(sql), re.I | re.M))


def facts(pairs, settings=None, timeout=110, jars=()):
    """pairs: list of dicts with old, new (SQL text), optional savepoint and real_path. One JVM for all."""
    classpath = [compiled(HERE / "java"), *flink_jars(), *map(str, jars)]
    work = Path(tempfile.mkdtemp(prefix="savepoint-check-")).resolve()
    try:
        job = {"settings": {**SETTINGS, **(settings or {})}, "pairs": []}
        for p in pairs:
            job["pairs"].append({"old": p["old"], "new": p["new"], "real_path": bool(p.get("real_path")),
                                 "write_savepoint": p.get("write_savepoint"),
                                 "savepoint": str(Path(p["savepoint"]).resolve()) if p.get("savepoint") else None})
        (work / "in.json").write_text(json.dumps(job), encoding="utf-8")
        (work / "log4j2.properties").write_text(
            "rootLogger.level = ERROR\nrootLogger.appenderRef.c.ref = C\nappender.c.name = C\n"
            "appender.c.type = CONSOLE\nappender.c.layout.type = PatternLayout\nappender.c.layout.pattern = %m%n%ex\n")
        cmd = [exe("java"), *java_opts(), "-Xmx512m", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1",
               "-XX:MaxMetaspaceSize=384m", "-Duser.timezone=UTC", "-Duser.language=en", "-Dfile.encoding=UTF-8",
               f"-Djava.io.tmpdir={work}", f"-Dlog4j.configurationFile={(work / 'log4j2.properties').as_uri()}",
               "-cp", os.pathsep.join(classpath), "chk.Main", "facts", str(work / "in.json"), str(work / "out.json")]
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env(),
                               cwd=str(work), stdin=subprocess.DEVNULL, timeout=timeout)
        except subprocess.TimeoutExpired:
            raise PlannerError(f"planning did not finish in {timeout} s")
        if r.returncode or not (work / "out.json").exists():
            raise PlannerError("the planner JVM failed\n" + (r.stdout + r.stderr)[-6000:])
        out = json.loads((work / "out.json").read_text(encoding="utf-8"))
        for p, f in zip(pairs, out):
            f["settings"] = [session_settings(p["old"]), session_settings(p["new"])]
        return out
    finally:
        shutil.rmtree(work, ignore_errors=True)
