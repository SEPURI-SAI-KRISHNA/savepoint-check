package chk;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.streaming.api.operators.SourceOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.util.ExceptionUtils;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.DataInputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Collects the facts the Python part judges. No cluster, no job, no row processed.
 *
 * <pre>java chk.Main facts jobs.json OUT.json</pre>
 *
 * jobs.json: {"pairs": [{"old": sql, "new": sql, "savepoint": dir or null, "real_path": bool}], "settings": {...}}
 */
public final class Main {
    static final ObjectMapper M = new ObjectMapper();

    public static void main(String[] a) throws Exception {
        int code = 0;
        try {
            Map<?, ?> in = M.readValue(Files.readAllBytes(Paths.get(a[1])), Map.class);
            Map<String, String> settings = new LinkedHashMap<>();
            ((Map<?, ?>) in.get("settings")).forEach((k, v) -> settings.put(String.valueOf(k), String.valueOf(v)));
            List<Object> out = new ArrayList<>();
            for (Object p : (List<?>) in.get("pairs")) {
                out.add(pair((Map<?, ?>) p, settings));
            }
            Files.write(Paths.get(a[2]), M.writeValueAsBytes(out));
        } catch (Throwable t) {
            t.printStackTrace();
            code = 1;
        }
        System.out.flush();
        System.err.flush();
        Runtime.getRuntime().halt(code); // the planner leaves non-daemon threads behind
    }

    static Map<String, Object> pair(Map<?, ?> p, Map<String, String> settings) throws Exception {
        Map<String, Object> out = new LinkedHashMap<>();
        Map<String, Planner.Planned> planned = new HashMap<>();
        for (String side : new String[] {"old", "new"}) {
            String sql = (String) p.get(side);
            Map<String, Object> m = new LinkedHashMap<>();
            out.put(side, m);
            try {
                Configuration conf = Configuration.fromMap(settings);
                Planner.Planned d = Planner.plan(sql, conf);
                planned.put(side, d);
                m.put("plan", d.planJson == null ? null : M.readValue(d.planJson, Map.class));
                m.put("plan_error", d.planError);
                m.put("changelog", d.changelog);
                if (Boolean.TRUE.equals(p.get("real_path"))) {
                    m.put("real_path_ids", Planner.idsOfRealPath(sql, Configuration.fromMap(settings)));
                }
            } catch (Throwable t) {
                m.put("error", text(t));
            }
        }
        if (planned.size() < 2) {
            return out;
        }
        if (p.get("write_savepoint") != null) {
            ExampleSavepoint.write(planned.get("old"), Paths.get((String) p.get("write_savepoint")));
        }
        CheckpointMetadata md = p.get("savepoint") == null ? null : load((String) p.get("savepoint"));
        Map<String, OperatorState> saved = new HashMap<>();
        if (md != null) {
            List<Object> l = new ArrayList<>();
            for (OperatorState s : md.getOperatorStates()) {
                saved.put(s.getOperatorID().toHexString(), s);
                l.add(describe(s));
            }
            out.put("savepoint", l);
        }
        Map<String, DryRun.Result> olds = new HashMap<>();
        Map<String, Integer> maxPar = new HashMap<>();
        for (String side : new String[] {"old", "new"}) {
            List<Object> ops = new ArrayList<>();
            for (Planner.Op op : planned.get(side).ops) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("id", op.id);
                m.put("stream_node", op.streamNode);
                m.put("inputs", op.inputs);
                m.put("exec_node", op.execNode);
                m.put("name", op.name);
                m.put("description", op.description);
                m.put("task", op.vertex.getName());
                ClassLoader cl = Main.class.getClassLoader();
                boolean keyed = op.config.getStateKeySerializer(cl) != null;
                m.put("keyed", keyed);
                m.put("max_parallelism", op.vertex.getMaxParallelism());
                StreamOperatorFactory<?> f = op.config.getStreamOperatorFactory(cl);
                m.put("factory", f == null ? null : f.getClass().getSimpleName());
                m.put("runtime_class", runtimeClass(f));
                m.put("non_keyed_state", nonKeyedState(f));
                int max = op.vertex.getMaxParallelism() > 0 ? op.vertex.getMaxParallelism() : 128;
                if (keyed) {
                    DryRun.Result r = DryRun.open(op, null, max);
                    m.put("states", r.states);
                    m.put("open_error", r.error == null ? null : text(r.error));
                    if (side.equals("old")) {
                        olds.put(op.id, r);
                        maxPar.put(op.id, max);
                    } else if (r.error == null) {
                        restore(op, m, olds.get(op.id), saved.get(op.id), max, maxPar);
                    }
                }
                ops.add(m);
            }
            ((Map<String, Object>) out.get(side)).put("operators", ops);
        }
        return out;
    }

    /** Opens the new operator on top of what the old one saved. Flink's own checks decide. */
    private static void restore(
            Planner.Op op, Map<String, Object> m, DryRun.Result old, OperatorState saved, int max, Map<String, Integer> maxPar) {
        KeyedStateHandle h = old == null ? null : old.handle;
        String from = "old query";
        if (saved != null) {
            for (OperatorSubtaskState s : saved.getStates()) {
                // Real saved state is used when it is small enough to load into this small JVM.
                if (!s.getManagedKeyedState().isEmpty() && s.getManagedKeyedState().getStateSize() < 32L * 1024 * 1024) {
                    h = s.getManagedKeyedState().iterator().next();
                    max = saved.getMaxParallelism();
                    from = "savepoint";
                    break;
                }
            }
        } else if (old != null && maxPar.get(op.id) != null) {
            max = maxPar.get(op.id);
        }
        if (h == null) {
            return;
        }
        DryRun.Result r = DryRun.open(op, DryRun.subtask(h), max);
        m.put("restore_from", from);
        m.put("restore_error", r.error == null ? null : text(r.error));
        m.put("restore_stack", r.error == null ? null : ExceptionUtils.stringifyException(r.error));
    }

    static String text(Throwable t) {
        List<String> l = new ArrayList<>();
        for (Throwable c = t; c != null && l.size() < 6; c = c.getCause()) {
            String msg = String.valueOf(c.getMessage());
            int more = msg.indexOf("Was expecting");  // the parser lists every possible token
            String s = c.getClass().getSimpleName() + ": " + (more > 0 ? msg.substring(0, more) : msg).trim();
            if (l.isEmpty() || !l.get(l.size() - 1).endsWith(s)) {
                l.add(s.length() > 1500 ? s.substring(0, 1500) + "..." : s);
            }
        }
        return String.join(" | ", l);
    }

    /** Class of the operator or user function, e.g. GroupAggFunction. Shows which variant the planner chose. */
    static String runtimeClass(StreamOperatorFactory<?> f) {
        Object o = field(f, "operator");
        Object fn = o == null ? null : field(o, "userFunction");
        return fn != null ? fn.getClass().getName() : o != null ? o.getClass().getName() : f == null ? null : f.getClass().getName();
    }

    /** What an operator keeps outside keyed state, as far as its type tells. */
    static String nonKeyedState(StreamOperatorFactory<?> f) {
        if (f instanceof SourceOperatorFactory) {
            return "source position";
        }
        if (f == null) {
            return null;
        }
        String n = f.getClass().getSimpleName();
        if (n.equals("SinkWriterOperatorFactory")) {
            Object sink = field(f, "sink");
            if (sink instanceof org.apache.flink.api.connector.sink2.SupportsWriterState) {
                return "sink writer state";
            }
            return null;
        }
        if (n.contains("Committer")) {
            return "sink transactions waiting for commit";
        }
        if (n.contains("AsyncWait") || n.contains("DeltaJoin")) {
            return "requests in flight";
        }
        Object op = field(f, "operator");
        Object fn = op == null ? null : field(op, "userFunction");
        if (fn instanceof org.apache.flink.streaming.api.checkpoint.CheckpointedFunction) {
            return op.getClass().getSimpleName().contains("Source") ? "source position" : "operator list state";
        }
        for (Class<?> c = op == null ? null : op.getClass(); c != null && !c.getName().startsWith("org.apache.flink.streaming.api.operators.Abstract"); c = c.getSuperclass()) {
            try {
                c.getDeclaredMethod("initializeState", org.apache.flink.runtime.state.StateInitializationContext.class);
                return "operator list state";
            } catch (NoSuchMethodException e) {
                // look at the parent class
            }
        }
        return op == null && f.getClass().getName().contains("connector") ? "unknown connector state" : null;
    }

    static Object field(Object o, String name) {
        for (Class<?> c = o == null ? null : o.getClass(); c != null; c = c.getSuperclass()) {
            try {
                Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f.get(o);
            } catch (NoSuchFieldException e) {
                // look at the parent class
            } catch (Throwable t) {
                return null;
            }
        }
        return null;
    }

    // ------------------------------------------------------------------ savepoint

    static CheckpointMetadata load(String dir) throws Exception {
        Path meta = Paths.get(dir);
        meta = Files.isDirectory(meta) ? meta.resolve("_metadata") : meta;
        try (DataInputStream in = new DataInputStream(Files.newInputStream(meta))) {
            return Checkpoints.loadCheckpointMetadata(in, Main.class.getClassLoader(), meta.getParent().toUri().toString());
        }
    }

    static Map<String, Object> describe(OperatorState s) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", s.getOperatorID().toHexString());
        m.put("uid", Compat.operatorUid(s));
        m.put("name", Compat.operatorName(s));
        m.put("max_parallelism", s.getMaxParallelism());
        boolean has = s.getCoordinatorState() != null;
        Map<String, Object> keyed = new TreeMap<>();
        List<String> operator = new ArrayList<>();
        for (OperatorSubtaskState t : s.getStates()) {
            has |= t.hasState();
            for (OperatorStateHandle h : t.getManagedOperatorState()) {
                h.getStateNameToPartitionOffsets().keySet().forEach(n -> {
                    if (!operator.contains(n)) {
                        operator.add(n);
                    }
                });
            }
            for (KeyedStateHandle h : t.getManagedKeyedState()) {
                if (keyed.isEmpty()) {
                    try {
                        DryRun.describe(h, keyed);
                    } catch (Throwable e) {
                        keyed.put("(unreadable)", text(e));
                    }
                }
            }
        }
        m.put("has_state", has);
        m.put("keyed_states", keyed);
        m.put("operator_states", operator);
        return m;
    }

    private Main() {}
}
