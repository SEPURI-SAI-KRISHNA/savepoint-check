package chk;

import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentInternal;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.StatementSetOperation;
import org.apache.flink.table.planner.delegation.DefaultExecutor;
import org.apache.flink.table.planner.delegation.StreamPlanner;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph;
import org.apache.flink.table.planner.plan.nodes.physical.stream.StreamPhysicalRel;
import org.apache.flink.table.planner.plan.utils.ChangelogPlanUtils;
import org.apache.flink.util.ExceptionUtils;

import org.apache.calcite.rel.RelNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Plans one SQL script with Flink's own planner, without submitting anything. */
final class Planner {

    /** One runtime operator of the job. */
    static final class Op {
        String id;
        int streamNode;
        int execNode = -1;
        String name;
        String description;
        StreamConfig config;
        JobVertex vertex;
        List<Integer> inputs = new ArrayList<>();
    }

    static final class Planned {
        String planJson;
        String planError;
        Map<Integer, String> changelog = new LinkedHashMap<>();
        List<Op> ops = new ArrayList<>();
        StreamGraph stream;
    }

    /** Never submits: used to get the graph that executeSql would have sent to the cluster. */
    static final class Capturing extends StreamExecutionEnvironment {
        StreamGraph graph;

        Capturing(Configuration c) {
            super(c);
        }

        @Override
        public JobClient executeAsync(StreamGraph g) {
            graph = g;
            throw new Captured();
        }
    }

    static final class Captured extends RuntimeException {}

    static List<String> statements(String sql) {
        List<String> out = new ArrayList<>();
        Matcher m =
                Pattern.compile("'(?:[^']|'')*'|`[^`]*`|--[^\\n]*|/\\*(?!\\+).*?\\*/|;|[^'`;/-]+|.", Pattern.DOTALL).matcher(sql);
        StringBuilder b = new StringBuilder();
        while (m.find()) {
            String t = m.group();
            if (t.equals(";")) {
                out.add(b.toString().trim());
                b.setLength(0);
            } else if (t.startsWith("--") || t.startsWith("/*") && t.length() > 2) {
                b.append(' ');
            } else {
                b.append(t);
            }
        }
        out.add(b.toString().trim());
        out.removeIf(String::isEmpty);
        return out;
    }

    /** Runs the DDL and returns the INSERT statements. SET lines become session options. */
    static List<String> prepare(StreamTableEnvironment t, String sql) {
        Pattern begin = Pattern.compile("^(EXECUTE\\s+STATEMENT\\s+SET\\s+)?BEGIN(\\s+STATEMENT\\s+SET)?\\s*", Pattern.CASE_INSENSITIVE);
        Pattern set = Pattern.compile("^SET\\s+'([^']+)'\\s*=\\s*'([^']*)'$", Pattern.CASE_INSENSITIVE);
        List<String> inserts = new ArrayList<>();
        for (String s : statements(sql)) {
            Matcher m = begin.matcher(s);
            if (m.find()) {
                s = s.substring(m.end()).trim();
            }
            Matcher o = set.matcher(s);
            if (s.isEmpty() || s.equalsIgnoreCase("END")) {
                continue;
            }
            if (o.matches()) {
                t.getConfig().set(o.group(1), o.group(2));
            } else if (s.regionMatches(true, 0, "INSERT", 0, 6)) {
                inserts.add(s);
            } else {
                t.executeSql(s);
            }
        }
        if (inserts.isEmpty()) {
            throw new IllegalArgumentException("no INSERT INTO found");
        }
        return inserts;
    }

    static StreamTableEnvironment tables(StreamExecutionEnvironment env) {
        return StreamTableEnvironment.create(env, EnvironmentSettings.newInstance().inStreamingMode().build());
    }

    static Planned plan(String sql, Configuration conf) throws Exception {
        Capturing env = new Capturing(conf);
        StreamTableEnvironment t = tables(env);
        List<ModifyOperation> mods = new ArrayList<>();
        TableEnvironmentInternal ti = (TableEnvironmentInternal) t;
        for (String s : prepare(t, sql)) {
            for (Operation o : ti.getParser().parse(s)) {
                if (o instanceof StatementSetOperation) {
                    mods.addAll(((StatementSetOperation) o).getOperations());
                } else {
                    mods.add((ModifyOperation) o);
                }
            }
        }
        // The same steps as PlannerBase.translate, kept apart so that the exec graph stays reachable.
        StreamPlanner p = (StreamPlanner) ((org.apache.flink.table.api.internal.TableEnvironmentImpl) t).getPlanner();
        p.beforeTranslation();
        List<RelNode> rels = new ArrayList<>();
        for (ModifyOperation m : mods) {
            rels.add(p.translateToRel(m));
        }
        List<RelNode> physical =
                scala.collection.JavaConverters.seqAsJavaListConverter(
                                p.optimize(scala.collection.JavaConverters.asScalaBufferConverter(rels).asScala()))
                        .asJava();
        ExecNodeGraph g =
                p.translateToExecNodeGraph(
                        scala.collection.JavaConverters.asScalaBufferConverter(physical).asScala(), false);
        Planned out = new Planned();
        for (int i = 0; i < physical.size() && i < g.getRootNodes().size(); i++) {
            changelog(physical.get(i), g.getRootNodes().get(i), out.changelog);
        }
        List<Transformation<?>> tr = p.translateToPlan(g);
        p.afterTranslation();
        try {
            out.planJson = Compat.planJson(p.createSerdeContext(), g);
        } catch (Throwable e) {
            out.planError = Main.text(e);
        }
        out.stream =
                (StreamGraph)
                        new DefaultExecutor(env).createPipeline(tr, t.getConfig().getConfiguration(), "checked job");
        operators(out, g);
        return out;
    }

    /** Operator IDs of the job that executeSql would really submit. Used only by the self test. */
    static List<String> idsOfRealPath(String sql, Configuration conf) throws Exception {
        Capturing env = new Capturing(conf);
        StreamTableEnvironment t = tables(env);
        List<String> inserts = prepare(t, sql);
        try {
            if (inserts.size() == 1) {
                t.executeSql(inserts.get(0));
            } else {
                StatementSet set = t.createStatementSet();
                inserts.forEach(set::addInsertSql);
                set.execute();
            }
        } catch (Throwable e) {
            if (!ExceptionUtils.findThrowable(e, Captured.class).isPresent()) {
                throw e;
            }
        }
        List<String> ids = new ArrayList<>();
        for (JobVertex v : env.graph.getJobGraph().getVertices()) {
            v.getOperatorIDs().forEach(x -> ids.add(x.getGeneratedOperatorID().toHexString()));
        }
        Collections.sort(ids);
        return ids;
    }

    /** Rel tree and exec graph have the same shape, so walking both gives each exec node its changelog mode. */
    private static void changelog(RelNode rel, ExecNode<?> node, Map<Integer, String> out) {
        if (out.containsKey(node.getId()) || !(rel instanceof StreamPhysicalRel)) {
            return;
        }
        scala.Option<ChangelogMode> mode = ChangelogPlanUtils.getChangelogMode((StreamPhysicalRel) rel);
        StringBuilder kinds = new StringBuilder();
        if (mode.isDefined()) {
            mode.get().getContainedKinds().stream().sorted().forEach(k -> kinds.append(k.shortString()).append(' '));
        }
        out.put(node.getId(), kinds.toString().trim());
        List<ExecEdge> edges = node.getInputEdges();
        for (int i = 0; i < edges.size() && edges.size() == rel.getInputs().size(); i++) {
            changelog(rel.getInput(i), edges.get(i).getSource(), out);
        }
    }

    private static void operators(Planned out, ExecNodeGraph g) {
        // Transformations created by each exec node: everything between its result and its inputs' results.
        Map<Integer, Integer> owner = new HashMap<>();
        Map<Integer, ExecNode<?>> nodes = new LinkedHashMap<>();
        for (ExecNode<?> r : g.getRootNodes()) {
            collect(r, nodes);
        }
        for (ExecNode<?> n : nodes.values()) {
            Transformation<?> own = ((ExecNodeBase<?>) n).getTransformation();
            if (own != null) {
                own(own, n, owner);
            }
        }
        ClassLoader cl = Planner.class.getClassLoader();
        JobGraph job = out.stream.getJobGraph();
        Map<Integer, Op> byNode = new HashMap<>();
        for (JobVertex v : job.getVerticesSortedTopologicallyFromSources()) {
            StreamConfig head = new StreamConfig(v.getConfiguration());
            Map<Integer, StreamConfig> chain = new java.util.TreeMap<>(head.getTransitiveChainedTaskConfigsWithSelf(cl));
            for (Map.Entry<Integer, StreamConfig> e : chain.entrySet()) {
                Op op = new Op();
                op.config = e.getValue();
                op.vertex = v;
                op.id = op.config.getOperatorID().toHexString();
                op.streamNode = op.config.getVertexID();
                StreamNode sn = out.stream.getStreamNode(op.streamNode);
                op.name = sn.getOperatorName();
                op.description = sn.getOperatorDescription();
                sn.getInEdges().forEach(x -> op.inputs.add(x.getSourceId()));
                Matcher m = Pattern.compile("\\[(\\d+)\\]").matcher(String.valueOf(op.name));
                if (owner.containsKey(op.streamNode)) {
                    op.execNode = owner.get(op.streamNode);
                } else if (m.find()) {
                    op.execNode = Integer.parseInt(m.group(1));
                }
                byNode.put(op.streamNode, op);
                out.ops.add(op);
            }
        }
        // Operators added later by the sink translator (writer, committer) belong to the node before them.
        for (Op op : out.ops) {
            for (Op o = op; op.execNode < 0 && o != null && !o.inputs.isEmpty(); ) {
                o = byNode.get(o.inputs.get(0));
                op.execNode = o == null ? -1 : o.execNode;
            }
        }
    }

    private static void collect(ExecNode<?> n, Map<Integer, ExecNode<?>> out) {
        if (out.putIfAbsent(n.getId(), n) == null) {
            n.getInputEdges().forEach(e -> collect(e.getSource(), out));
        }
    }

    private static void own(Transformation<?> t, ExecNode<?> n, Map<Integer, Integer> owner) {
        for (ExecEdge e : n.getInputEdges()) {
            if (((ExecNodeBase<?>) e.getSource()).getTransformation() == t) {
                return;
            }
        }
        if (owner.putIfAbsent(t.getId(), n.getId()) == null) {
            t.getInputs().forEach(i -> own(i, n, owner));
        }
    }

    private Planner() {}
}
