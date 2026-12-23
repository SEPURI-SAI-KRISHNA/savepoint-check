# Flink SQL: a changed query can restore old state without an error and give wrong results

`SilentRestore.java` is one file that uses only public Flink API, a local cluster inside the JVM, and the `filesystem`, `csv` and
`print` connectors and formats that ship with Flink. For each edit it does this:

1. Runs the **new** query on all input, without a savepoint. This gives the expected result.
2. Runs the **old** query on day 1 of the input and stops it with a savepoint.
3. Starts the **new** query from that savepoint (strict, no `--allowNonRestoredState`), adds day 2, and compares.

## Run it
You need a JDK (11 or newer; tested with 17) and an unpacked Flink binary from https://flink.apache.org/downloads/. It takes about a
minute. No cluster has to be running. Set `FLINK_HOME` to the unpacked folder and run this next to `SilentRestore.java`:

Linux or macOS
```
java -Xmx512m -cp "$FLINK_HOME/lib/*" SilentRestore.java
```
Windows (PowerShell)
```
java -Xmx512m -cp "$env:FLINK_HOME\lib\*" SilentRestore.java
```
Or compile first:
```
javac -cp "$FLINK_HOME/lib/*" SilentRestore.java                            # Windows: "$env:FLINK_HOME\lib\*"
java -Xmx512m -cp "$FLINK_HOME/lib/*:." SilentRestore                       # Windows: "$env:FLINK_HOME\lib\*;."
```
Small folders named `silent-restore-*` stay behind in the temp folder of the JVM. To see whether a setting matters, add it at the
end, for example `state.backend.type=rocksdb`. On Windows RocksDB also needs a short folder: `state.backend.rocksdb.localdir=C:/r`.

## Results (2026-12-23, Windows 11, Java 17.0.21, same file on all versions)
| Edit | Flink 1.20.6 | Flink 2.2.2 | Flink 2.4.0 |
|---|---|---|---|
| none (control) | correct | correct | correct |
| `SUM(amount)` to `MAX(amount)` | **no error, 1 of 2 rows wrong** | same | same |
| `GROUP BY buyer` to `GROUP BY payer` | **no error, 2 of 2 rows wrong** | same | same |
| `ROW_NUMBER() ... <= 2` to `<= 3` | **no error, 1 of 6 rows wrong** | same | same |
| `JOIN ... ON o.buyer = c.id` to `ON o.payer = c.id` | **no error, 1 of 7 rows wrong** | same | same |
| `SUM(amount)` to `AVG(amount)` (control) | refused, `StateMigrationException` | same | same |

Every version was run at least twice, with the same tables each time. On 2.4.0 RocksDB gave the same tables too. Linux was not tested.

## Check one by hand: SUM to MAX
| Buyer | Day 1 | Day 2 | Largest amount | Result after the restore |
|---|---|---|---|---|
| ann | 40, 55, 30 (sum 125) | 20 | 55 | **125** |
| bob | 10, 70 (sum 80) | 90 | 90 | 90, right only because 90 is more than 80 |

The restored MAX query takes the old sum for the largest amount so far. It prints `-U[bob, 80], +U[bob, 90]`, although no order of bob has the
amount 80. For ann it prints nothing, because 20 is not more than 125, so the 125 of the old job stays in the result table.

## Why Flink accepts it
- Operators without a `uid` get an ID from their position in the job graph, not from what they calculate (`StreamGraphHasherV2`). All
  edits above keep the shape of the graph, so the old state is handed to the new operator.
- The operator then compares the **types** of old and new state. SUM and MAX of a BIGINT both keep one BIGINT, so they pass. AVG keeps two
  numbers, a sum and a count, so it is refused. This shows that the check exists, and that it cannot see a change of meaning.

## Questions a reader may ask
- **Does a setting cause this?** The program sets only the parallelism (1, so that the marker rows show when a file is done), the savepoint
  path, and the interval at which the source looks for new files. Everything else is a Flink default.
- **Is input read twice or lost?** The unchanged query gives the correct result through the same steps.
- **Why do some lines say "not updated by the restored job"?** The result table holds the rows of the old job, updated by the rows of the new job,
  as in an upsert sink. A row that the new job did not print again keeps its old value.
- **Is this documented?** Only in part. The 2.4 docs (page "Upgrading Applications and Flink Versions", section "Changing the Query") say that joins and
  aggregations keep their state if their operator ID stays the same. They warn about a restore "without an error" that leaves the state with the old
  keys, but only for process table functions, not for built-in aggregations, Top-N or joins. Until
  2026-11-18 the docs said more strictly: "Savepoints are only supported if both the query and the Flink version remain constant" (removed in PR 29934).
  Neither text says that Flink may accept the savepoint and give wrong results.
