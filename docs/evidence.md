# Evidence and limits

All runs were made on 2026-12-23 on one Windows 11 machine with Java 17, parallelism 1 and the heap state backend. The work was done by separate
sessions of an AI tool. "Blind" means that the session that wrote the tool was told not to open the cases or their results.

## 1. Blind comparison with real restores (Flink 2.4.0)
For each of 22 query changes: run the old query, stop it with a savepoint, start the new query from it (strict, without
`--allowNonRestoredState`), and compare the result with a run of the new query without a savepoint. The cases and predictions were fixed by checksum
before the first result.

| Source | Answers that match the real run | Silently wrong in Flink | Named by the tool |
|---|---|---|---|
| JSON files | 22 of 22 | 9 | 9 |
| Kafka, one partition | 21 of 22 | 9 | 9 |

The miss is an added `WHERE` with Kafka. The tool says `SILENTLY_WRONG`. The case expected the filter to apply only to new rows, and that is what
Flink did. With files Flink refuses the same change, which the tool said correctly.

The 22 changes were chosen to be difficult. They do not show how often such changes happen.

## 2. Harmless changes
14 rewrites that do not change the meaning restored correctly in Flink, and the tool said `SAFE` for all 14.

## 3. Edits from public projects
47 edits of SQL jobs from 23 public repositories were given to the tool. **These jobs were not run**, so this shows only what the tool says:

| Answer | First version | With the rename question |
|---|---|---|
| `FLINK_WILL_REFUSE` | 26 | 26 |
| `SILENTLY_WRONG` | 16 | 9 |
| `CANNOT_TELL` | 0 | 5 |
| `SAFE` | 5 | 7 |

Reading the 16 by hand: 8 were real, 2 harmless in practice, and 6 clear false alarms, mostly renamed columns. After the fix none of the 6 is
`SILENTLY_WRONG`. Of the 8 real ones 7 are still flagged and 1 became a question. Most of these projects are demos, their connector options were
replaced, and 45% of the changed jobs could not be planned at all.

## 4. Renames
11 more cases were run in Flink: 6 harmless ones restored correctly (the tool says `SAFE` for 2 and asks about 4), and 5 dangerous lookalikes gave wrong
results (it flags 3 and asks about 2). The same author wrote these cases and the fix, so this is not an independent test.

## 5. Tests of this repository
106 pairs, with answers worked out by hand from Flink's restore rules. They pass on 1.20.6, 2.2.2 and 2.4.0. One answer depends on the version: 1.20
refuses a job that adds a state TTL to existing state, 2.2 and 2.4 accept it. Real restores on 1.20.6 and 2.2.2 were made only for the changes in
[`repro`](../repro/README.md).

## Not tested
Several Kafka partitions, parallelism above 1, state TTL that expires, formats other than JSON and CSV, large state, and state backends
other than heap (the reproduction was also run once with RocksDB).

# How it works
| Step | File |
|---|---|
| Start one JVM with your Flink distribution | `planner.py` |
| Plan both queries with Flink's planner, build the job graph, and read each operator's ID from it | `java/chk/Planner.java` |
| Open each operator that has state on an empty backend, snapshot it, and open the new operator on that snapshot. Flink's own code decides whether the layout fits | `java/chk/DryRun.java` |
| Trace every column and row set back to source tables, and describe what each state holds | `meaning.py` |
| Match old and new by ID, compare the meaning, follow sources and sinks, and decide | `cli.py` |
