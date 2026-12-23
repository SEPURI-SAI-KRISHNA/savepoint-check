package chk;

import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;

import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * For the tests only: writes a savepoint folder with the operators and state layouts of a planned job, but no
 * rows. It comes from the same dry run as the checks, so it tests the reading of savepoints, not the IDs.
 */
final class ExampleSavepoint {

    static void write(Planner.Planned job, Path dir) throws Exception {
        List<OperatorState> all = new ArrayList<>();
        ClassLoader cl = ExampleSavepoint.class.getClassLoader();
        for (Planner.Op op : job.ops) {
            OperatorState s = Compat.operatorState(op.name, OperatorID.fromJobVertexID(org.apache.flink.runtime.jobgraph.JobVertexID.fromHexString(op.id)), 1, 128);
            if (op.config.getStateKeySerializer(cl) != null) {
                s.putState(0, DryRun.subtask(DryRun.open(op, null, 128).handle));
            } else if (Main.nonKeyedState(op.config.getStreamOperatorFactory(cl)) != null) {
                s.setCoordinatorState(new ByteStreamStateHandle("position", new byte[] {1, 2, 3}));
            }
            all.add(s);
        }
        Files.createDirectories(dir);
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(dir.resolve("_metadata")))) {
            Compat.storeMetadata(new CheckpointMetadata(1L, all, Collections.emptyList()), out);
        }
    }

    private ExampleSavepoint() {}
}
