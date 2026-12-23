package chk;

import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.table.planner.plan.nodes.exec.serde.SerdeContext;

import java.io.DataOutputStream;
import java.lang.reflect.Method;
import java.util.Optional;

/** The few internal Flink calls that differ between 1.20 and 2.x. */
final class Compat {
    /** The class that writes a plan as JSON has another name in 1.20. */
    static String planJson(SerdeContext context, Object graph) throws Exception {
        String serde = SerdeContext.class.getPackageName();
        Method writer;
        try {
            writer = Class.forName(serde + ".CompiledPlanSerdeUtil").getMethod("createJsonObjectWriter", SerdeContext.class);
        } catch (ClassNotFoundException e) {
            writer = Class.forName(serde + ".JsonSerdeUtil").getMethod("createObjectWriter", SerdeContext.class);
        }
        Object json = writer.invoke(null, context);
        return (String) json.getClass().getMethod("writeValueAsString", Object.class).invoke(json, graph);
    }

    /** Savepoints of 1.20 do not store the name of an operator. */
    static OperatorState operatorState(String name, OperatorID id, int parallelism, int maxParallelism) throws Exception {
        try {
            return OperatorState.class.getConstructor(String.class, String.class, OperatorID.class, int.class, int.class)
                    .newInstance(name, null, id, parallelism, maxParallelism);
        } catch (NoSuchMethodException e) {
            return OperatorState.class.getConstructor(OperatorID.class, int.class, int.class).newInstance(id, parallelism, maxParallelism);
        }
    }

    static void storeMetadata(CheckpointMetadata metadata, DataOutputStream out) throws Exception {
        Method store;
        try {
            store = Checkpoints.class.getMethod("storeCheckpointMetadataWithoutExclusiveDir", CheckpointMetadata.class, DataOutputStream.class);
        } catch (NoSuchMethodException e) {
            store = Checkpoints.class.getMethod("storeCheckpointMetadata", CheckpointMetadata.class, DataOutputStream.class);
        }
        store.invoke(null, metadata, out);
    }

    static String operatorName(OperatorState state) {
        return optional(state, "getOperatorName");
    }

    static String operatorUid(OperatorState state) {
        return optional(state, "getOperatorUid");
    }

    private static String optional(OperatorState state, String getter) {
        try {
            return (String) ((Optional<?>) OperatorState.class.getMethod(getter).invoke(state)).orElse(null);
        } catch (NoSuchMethodException e) {
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private Compat() {}
}
