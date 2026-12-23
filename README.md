# savepoint-check

**You changed a Flink SQL query. Can the job continue from its savepoint, or will the old state give wrong results?**

When a changed job starts from a savepoint, Flink matches the saved state to operators by ID and checks that the data types fit. It does
not compare what the old and the new query mean. So some changes restore without any error and then return wrong results.

`savepoint-check` compares the two queries before you deploy. It is for Apache Flink SQL. It is a personal project in an early state, not
part of the Apache Flink project.

## Example

`SUM(kwh)` becomes `MAX(kwh)`. Flink restores this job without an error, and the old sum is then used as the current maximum:

```
$ savepoint-check --old examples/sum-to-max/old.sql --new examples/sum-to-max/new.sql
SILENTLY_WRONG: GroupAggregate: computes: value 1 was SUM(readings.kwh), now MAX(readings.kwh). The stored value goes on being updated as if it had been produced by the new function
```

To see the problem in Flink itself, without this tool, run [`repro/SilentRestore.java`](repro/README.md). It is one file and needs only a
Flink distribution.

## Answers

| Answer | Meaning | Exit code |
|---|---|---|
| `SAFE` | Every saved state goes to an operator that means the same as before | 0 |
| `FLINK_WILL_REFUSE` | Flink stops with an error | 2 |
| `SILENTLY_WRONG` | Flink starts, and results can be wrong without an error | 2 |
| `CANNOT_TELL` | The tool needs an answer from you, or does not know | 4 |

Exit code 1 means that the tool itself failed, for example because it could not plan a query. The exit codes make it usable in CI.

## Install

You need Python 3.11 or newer, a JDK 17, and an unpacked [Flink distribution](https://flink.apache.org/downloads/) of the version you run.
Tested with Flink 1.20.6, 2.2.2 and 2.4.0.

```
pip install git+https://github.com/SEPURI-SAI-KRISHNA/savepoint-check
export JAVA_HOME=/path/to/jdk-17
export FLINK_HOME=/path/to/flink-2.4.0
```

The first run compiles a few Java classes against your Flink version and keeps them in your cache folder.

## Use

```
savepoint-check --old old.sql --new new.sql --explain
```

Both files are complete SQL scripts: `CREATE TABLE` statements and the `INSERT`. The most useful options:

| Option | Use |
|---|---|
| `--jars a.jar:b.jar` | Connector and UDF JARs that the scripts need (separated by `;` on Windows) |
| `--conf KEY=VALUE` | A Flink setting that both jobs use, if it is not in the script. Repeat it for more |
| `--savepoint DIR` | Also check that the savepoint really came from the old script |
| `--renamed TABLE.OLD=NEW` | Your answer when the tool asks whether a source column only got a new name |
| `--not-renamed TABLE.OLD` | The opposite answer: the column now holds other data |
| `--explain`, `--report FILE` | The full reasoning as text, or as JSON |

**If the tool asks about a rename, check before you answer.** A wrong "yes" makes it say `SAFE`.

The tool plans the jobs with Flink's own planner and never starts them. It does open the operators on an empty in-memory state backend, which
calls `open()` of your user-defined aggregate functions. A connector or catalog may also contact its system while the query is planned.

## How far can you trust it?

- **22 query changes, compared with real Flink 2.4.0 jobs.** The changes and the tool were written without looking at each other. With file
  sources all 22 answers matched, with a Kafka source 21 of 22. 9 of the 22 were silently wrong in Flink, and the tool named all 9.
- **14 harmless rewrites** of queries: no false alarm.
- **47 edits from 23 public projects** showed what that set had missed: false alarms on renamed columns. They are now a question or `SAFE`.
- **106 more pairs** are the tests of this repository. Their expected answers were worked out by hand, not by running jobs.

Details and limits: [docs/evidence.md](docs/evidence.md). `SAFE` is not a guarantee. For an important job, also compare the results with a run of
the new query that starts without the savepoint.

## What it does not cover

- Jobs that run from a compiled plan, jobs with your own operator `uid`s, and DataStream programs.
- UDF code that changed under the same name. You get a warning only.
- Two different Flink versions for the old and the new job.
- RocksDB and ForSt differences: the layout check uses the heap state backend.
- Lookup joins, async joins, delta joins and process table functions. They get the strictest rule, and no test covers them.
- Rewrites that Flink's planner does not recognise as equal, such as `SUM(CASE WHEN c THEN x END)` and `SUM(x) FILTER (WHERE c)`. These can be
  false alarms.

A changed filter is reported as `SILENTLY_WRONG`, because the old rows in the state were chosen by the old filter. If you want the new filter to
apply only from now on, that restore is fine for you.

## Feedback

Has a changed query ever given you wrong results after a restore, or did the tool give a wrong answer? Please open an issue with both SQL
scripts, reduced and without private data, and your Flink version.

## How it was made

The code, tests and texts were written with Claude Code, an AI tool, and checked against real Flink runs as described above.

Licensed under the [Apache License 2.0](LICENSE). Apache Flink and Flink are trademarks of The Apache Software Foundation.
