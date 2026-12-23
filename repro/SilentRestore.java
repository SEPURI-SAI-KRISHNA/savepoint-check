import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.StateMigrationException;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A Flink SQL query is stopped with a savepoint, edited, and started again from that savepoint. For some edits Flink
 * accepts the old state although it means something else for the new query: no error, wrong results.
 *
 * <p>Needs a JDK and a Flink distribution, nothing else:
 *
 * <pre>
 *   javac -cp "$FLINK_HOME/lib/*" SilentRestore.java
 *   java -Xmx512m -cp "$FLINK_HOME/lib/*:." SilentRestore          (Windows: ; instead of :)
 * </pre>
 */
public class SilentRestore {

    // ---------------------------------------------------------------- input: two days of orders and customers

    // id, buyer, payer, amount
    static final String[] ORDERS_DAY_1 = {
        "1,ann,ann,40", "2,ann,ann,55", "3,ann,ann,30", "4,bob,ann,10", "5,bob,bob,70", "0,END1,END1,0"
    };
    static final String[] ORDERS_DAY_2 = {"6,ann,bob,20", "7,bob,ann,90", "0,END2,END2,0"};

    // id, city
    static final String[] CUSTOMERS_DAY_1 = {"ann,Paris", "END1,-"};
    static final String[] CUSTOMERS_DAY_2 = {"bob,Rome", "END2,-"};

    // The END rows are markers. There is one reader and it reads a file from top to bottom, so once the result for END1
    // has been printed, all of day 1 has been processed. This replaces sleeps. Markers are left out of the comparison.

    // ---------------------------------------------------------------- the edits

    public static void main(String[] args) {
        extraSettings = List.of(args);
        recordWhatThePrintConnectorWrites();
        int exitCode = 0;
        try {
            allEdits();
        } catch (Throwable t) {
            t.printStackTrace();
            exitCode = 1;
        }
        System.exit(exitCode); // the local cluster can leave threads behind
    }

    static void allEdits() throws Exception {
        String sumByBuyer = "SELECT buyer, SUM(amount) FROM orders GROUP BY buyer";
        String top2 =
                "SELECT buyer, pos, amount FROM (SELECT buyer, amount, ROW_NUMBER() OVER"
                        + " (PARTITION BY buyer ORDER BY amount DESC) AS pos FROM orders) WHERE pos <= 2";
        String joinOnBuyer =
                "SELECT o.id, o.buyer, o.payer, c.city FROM orders o JOIN customers c ON o.buyer = c.id";

        // Name, columns of the result table, how many of them are its key, old query, new query.
        String total = "who STRING, amount BIGINT";
        edit("CONTROL: query not changed", total, 1, sumByBuyer, sumByBuyer);
        edit("SUM to MAX", total, 1, sumByBuyer, sumByBuyer.replace("SUM", "MAX"));
        edit("GROUP BY another column", total, 1, sumByBuyer, sumByBuyer.replace("buyer", "payer"));
        edit("top 2 to top 3", "buyer STRING, pos BIGINT, amount BIGINT", 2, top2, top2.replace("<= 2", "<= 3"));
        edit(
                "JOIN on another column",
                "id INT, buyer STRING, payer STRING, city STRING",
                1,
                joinOnBuyer,
                joinOnBuyer.replace("o.buyer = c.id", "o.payer = c.id"));
        // AVG keeps two numbers per key (sum and count), SUM and MAX keep one. The type differs, so Flink notices.
        edit("CONTROL: SUM to AVG", total, 1, sumByBuyer, sumByBuyer.replace("SUM", "AVG"));

        console.println("\n==== Flink " + EnvironmentInformation.getVersion() + ", Java "
                + System.getProperty("java.version") + ", extra settings: " + extraSettings);
        summary.forEach(console::println);
    }

    static void edit(String name, String columns, int keyColumns, String oldQuery, String newQuery) throws Exception {
        console.println("\n==== " + name + "\n  old: " + oldQuery + "\n  new: " + newQuery);

        // Expected: the new query reads all input, without any savepoint.
        Path all = Files.createTempDirectory("silent-restore-all");
        addDay1(all);
        addDay2(all);
        printed.clear();
        JobClient fromScratch = start(all, columns, newQuery, null);
        waitUntilPrinted("END1", fromScratch);
        waitUntilPrinted("END2", fromScratch);
        fromScratch.cancel().get();
        List<String> expectedOutput = List.copyOf(printed);

        // Actual: the old query reads day 1 and is stopped with a savepoint ...
        Path input = Files.createTempDirectory("silent-restore-in");
        Path savepoints = Files.createTempDirectory("silent-restore-sp");
        addDay1(input);
        printed.clear();
        JobClient oldJob = start(input, columns, oldQuery, null);
        waitUntilPrinted("END1", oldJob);
        // Like "flink stop": CANONICAL is its default format, false means no --drain.
        String savepoint = oldJob.stopWithSavepoint(false, savepoints.toString(), SavepointFormatType.CANONICAL).get();
        List<String> oldOutput = List.copyOf(printed);

        // ... and the new query starts from that savepoint and reads day 2.
        printed.clear();
        addDay2(input);
        try {
            JobClient newJob = start(input, columns, newQuery, savepoint);
            waitUntilPrinted("END2", newJob);
            newJob.cancel().get();
        } catch (Exception e) {
            Throwable cause = e;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (!(cause instanceof StateMigrationException)) {
                throw e; // some other problem, not Flink's check of the old state
            }
            console.println("  Flink refused the savepoint: " + cause);
            report(name, "REFUSED by Flink (" + cause.getClass().getSimpleName() + ")");
            return;
        }
        List<String> newOutput = List.copyOf(printed);

        // The result table: the rows of the old job, updated by the rows of the new job. An upsert sink would hold this.
        Map<String, String> expected = new TreeMap<>();
        applyChanges(expectedOutput, keyColumns, expected);
        Map<String, String> actual = new TreeMap<>();
        applyChanges(oldOutput, keyColumns, actual);
        applyChanges(newOutput, keyColumns, actual);
        Map<String, String> writtenAfterRestore = new TreeMap<>();
        int newRows = applyChanges(newOutput, keyColumns, writtenAfterRestore);

        console.println("  printed by the old job:      " + withoutMarkers(oldOutput));
        console.println("  printed by the restored job: " + withoutMarkers(newOutput));
        console.printf("  %-10s %-20s %-20s%n", "key", "expected", "actual");
        int wrong = 0;
        TreeMap<String, String> keys = new TreeMap<>(expected);
        keys.putAll(actual);
        for (String key : keys.keySet()) {
            boolean same = String.valueOf(expected.get(key)).equals(actual.get(key));
            wrong += same ? 0 : 1;
            console.printf(
                    "  %-10s %-20s %-20s %s%s%n",
                    key,
                    expected.get(key),
                    actual.get(key),
                    same ? "ok" : "WRONG",
                    writtenAfterRestore.containsKey(key) ? "" : "  (not updated by the restored job)");
        }
        // Two empty tables would also be equal, but they would prove nothing.
        boolean valid = !expected.isEmpty() && !actual.isEmpty() && newRows > 0;
        String counts = keys.size() + " rows compared, " + newRows + " changes printed after the restore";
        report(
                name,
                !valid
                        ? "INVALID RUN, no output (" + counts + ")"
                        : wrong == 0 ? "correct (" + counts + ")" : "NO ERROR, " + wrong + " WRONG (" + counts + ")");
    }

    // ---------------------------------------------------------------- running a query

    /** Starts one INSERT INTO on a local Flink cluster inside this JVM. */
    static JobClient start(Path input, String columns, String query, String savepoint) throws Exception {
        Configuration conf = new Configuration();
        // One task per operator, so that the marker rows above work. It is not what causes the wrong results.
        conf.setString("parallelism.default", "1");
        if (savepoint != null) {
            // Same as "flink run -s <savepoint>". Strict: --allowNonRestoredState is NOT set.
            conf.setString("execution.state-recovery.path", savepoint);
        }
        // Nothing else is set. State backend, state TTL, mini-batch, operator ids: all are Flink's defaults.
        // To see whether a setting matters, give it as an argument: java ... SilentRestore state.backend.type=rocksdb
        for (String setting : extraSettings) {
            conf.setString(setting.split("=", 2)[0], setting.split("=", 2)[1]);
        }

        StreamTableEnvironment t =
                StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment(conf));
        // The monitor interval makes the source look for new files forever, so that day 2 can be added later. The source
        // keeps the names of the files it has read in its state; the restored job therefore reads day 2 only.
        String files = " WITH ('connector'='filesystem', 'format'='csv', 'source.monitor-interval'='200 ms', 'path'='";
        t.executeSql(
                "CREATE TABLE orders (id INT, buyer STRING, payer STRING, amount BIGINT)"
                        + files + input.resolve("orders") + "')");
        t.executeSql("CREATE TABLE customers (id STRING, city STRING)" + files + input.resolve("customers") + "')");
        t.executeSql(
                "CREATE TABLE result_table (" + columns + ")"
                        + " WITH ('connector'='print', 'print-identifier'='RESULT')");
        return t.executeSql("INSERT INTO result_table " + query).getJobClient().get();
    }

    static void waitUntilPrinted(String marker, JobClient job) throws Exception {
        CompletableFuture<?> end = job.getJobExecutionResult();
        for (int i = 0; i < 1200; i++) {
            if (printed.stream().anyMatch(row -> row.contains(marker))) {
                return;
            }
            if (end.isDone()) {
                end.get(); // throws the reason why the job failed
                throw new IllegalStateException("the job ended too early");
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("no result for " + marker + " after 60 seconds");
    }

    static void addDay1(Path input) throws Exception {
        addFile(input, "orders", "day1.csv", ORDERS_DAY_1);
        addFile(input, "customers", "day1.csv", CUSTOMERS_DAY_1);
    }

    static void addDay2(Path input) throws Exception {
        addFile(input, "orders", "day2.csv", ORDERS_DAY_2);
        addFile(input, "customers", "day2.csv", CUSTOMERS_DAY_2);
    }

    /** Writes the file elsewhere and moves it into place, so that Flink never sees half a file. */
    static void addFile(Path input, String table, String name, String[] rows) throws Exception {
        Files.createDirectories(input.resolve(table));
        Path complete = Files.write(input.resolve(table + "-" + name), List.of(rows));
        Files.move(complete, input.resolve(table).resolve(name));
    }

    // ---------------------------------------------------------------- reading the output of the print connector

    static final PrintStream console = System.out;
    static final List<String> printed = new CopyOnWriteArrayList<>();
    static final List<String> summary = new ArrayList<>();
    static List<String> extraSettings;

    /** The print connector writes lines like "RESULT> +U[ann, 95]" to System.out. Keep them in a list. */
    static void recordWhatThePrintConnectorWrites() {
        System.setOut(
                new PrintStream(console, true) {
                    @Override
                    public void println(String line) {
                        if (line.startsWith("RESULT> ")) {
                            printed.add(line.substring("RESULT> ".length()));
                        } else {
                            super.println(line);
                        }
                    }
                });
    }

    static List<String> withoutMarkers(List<String> changes) {
        List<String> rows = new ArrayList<>(changes);
        rows.removeIf(row -> row.contains("END"));
        return rows;
    }

    /** Applies +I, +U and -D by key (-U needs no action, a +U follows). Returns the number of changes. */
    static int applyChanges(List<String> changes, int keyColumns, Map<String, String> table) {
        List<String> rows = withoutMarkers(changes);
        for (String row : rows) {
            String[] values = row.substring(3, row.length() - 1).split(", ");
            String key = String.join(",", List.of(values).subList(0, keyColumns));
            if (row.startsWith("+")) {
                table.put(key, String.join(",", List.of(values).subList(keyColumns, values.length)));
            } else if (row.startsWith("-D")) {
                table.remove(key);
            }
        }
        return rows.size();
    }

    static void report(String name, String outcome) {
        console.println("  => " + outcome);
        summary.add(String.format("%-28s %s", name, outcome));
    }
}
