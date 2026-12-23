package chk;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.runtime.accumulators.AccumulatorRegistry;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.CheckpointType;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.PrioritizedOperatorSubtaskState;
import org.apache.flink.runtime.execution.Environment;
import org.apache.flink.runtime.executiongraph.ExecutionAttemptID;
import org.apache.flink.runtime.externalresource.ExternalResourceInfoProvider;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.query.KvStateRegistry;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.runtime.state.KeyGroupsStateHandle;
import org.apache.flink.runtime.state.KeyedBackendSerializationProxy;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.LocalRecoveryConfig;
import org.apache.flink.runtime.state.TaskStateManager;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.apache.flink.runtime.taskmanager.TaskManagerRuntimeInfo;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactoryUtil;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializerImpl;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeServiceFactory;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.util.SimpleUserCodeClassLoader;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Opens one keyed operator of a planned job against an in-memory state backend, the way a task would, but
 * without a cluster and without processing a row. Opening makes the operator register its states, so the
 * layout is Flink's own and not a re-implementation. Opening the NEW operator on the OLD operator's empty
 * snapshot runs Flink's real compatibility checks.
 */
final class DryRun {

    static final class Result {
        KeyedStateHandle handle;
        Throwable error;
        Map<String, Object> states = new java.util.TreeMap<>();
    }

    static Result open(Planner.Op op, OperatorSubtaskState restoreFrom, int maxParallelism) {
        Result r = new Result();
        StreamOperator<?> operator = null;
        CloseableRegistry registry = new CloseableRegistry();
        try {
            ClassLoader cl = DryRun.class.getClassLoader();
            StreamConfig cfg = op.config;
            Environment env = environment(op, restoreFrom, maxParallelism);
            Task task = (Task) unsafe().allocateInstance(Task.class);
            task.mailbox =
                    org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailbox.class.cast(
                            new org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl(Thread.currentThread()));
            set(StreamTask.class, task, "environment", env);
            set(StreamTask.class, task, "configuration", cfg);
            set(StreamTask.class, task, "cancelables", registry);
            StreamOperatorFactory<Object> factory = cfg.getStreamOperatorFactory(cl);
            Output<?> output = proxy(Output.class, Collections.emptyMap());
            operator = create(factory, task, cfg, output);
            HashMapStateBackend backend = new HashMapStateBackend();
            operator.initializeState(new StreamTaskStateInitializerImpl(env, backend));
            operator.open();
            OperatorSnapshotFutures f =
                    operator.snapshotState(
                            1L,
                            1L,
                            new CheckpointOptions(CheckpointType.CHECKPOINT, CheckpointStorageLocationReference.getDefault()),
                            new MemCheckpointStreamFactory(32 * 1024 * 1024));
            if (!f.getKeyedStateManagedFuture().isDone()) {
                f.getKeyedStateManagedFuture().run();
            }
            org.apache.flink.runtime.state.SnapshotResult<KeyedStateHandle> s = f.getKeyedStateManagedFuture().get();
            r.handle = s == null ? null : s.getJobManagerOwnedSnapshot();
            describe(r.handle, r.states);
        } catch (Throwable t) {
            r.error = t;
        } finally {
            try {
                if (operator != null) {
                    operator.close();
                }
            } catch (Throwable ignored) {
                // Only an empty in-memory operator is closed here.
            }
            try {
                registry.close();
            } catch (Throwable ignored) {
                // same
            }
        }
        return r;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static StreamOperator<?> create(StreamOperatorFactory factory, StreamTask task, StreamConfig cfg, Output out) {
        return (StreamOperator<?>)
                StreamOperatorFactoryUtil.createOperator(factory, task, cfg, out, proxy(org.apache.flink.runtime.operators.coordination.OperatorEventDispatcher.class, Collections.emptyMap())).f0;
    }

    static OperatorSubtaskState subtask(KeyedStateHandle h) {
        return OperatorSubtaskState.builder().setManagedKeyedState(h).build();
    }

    /** Names, kinds and serializer layouts of the keyed states in one handle. Reads the header only. */
    static void describe(KeyedStateHandle h, Map<String, Object> out) throws Exception {
        if (h == null) {
            return;
        }
        if (!(h instanceof KeyGroupsStateHandle)) {
            out.put("(unread)", h.getClass().getSimpleName());
            return;
        }
        try (org.apache.flink.core.fs.FSDataInputStream in = ((KeyGroupsStateHandle) h).openInputStream()) {
            KeyedBackendSerializationProxy<Object> p = new KeyedBackendSerializationProxy<>(DryRun.class.getClassLoader());
            p.read(new org.apache.flink.core.memory.DataInputViewStreamWrapper(in));
            out.put("(key)", Layout.of(p.getKeySerializerSnapshot()));
            for (StateMetaInfoSnapshot s : p.getStateMetaInfoSnapshots()) {
                Map<String, Object> d = new java.util.TreeMap<>();
                String kind = s.getOption(StateMetaInfoSnapshot.CommonOptionsKeys.KEYED_STATE_TYPE);
                d.put("kind", kind == null ? String.valueOf(s.getBackendStateType()) : kind);
                s.getSerializerSnapshotsImmutable().forEach((k, v) -> d.put(k, Layout.of(v)));
                out.put(s.getName(), d);
            }
        }
    }

    // ------------------------------------------------------------------ a task that never runs

    static final class Task extends StreamTask<Object, StreamOperator<Object>> {
        org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailbox mailbox;

        Task() throws Exception {
            super(null);
        }

        @Override
        protected void init() {}

        @Override
        public ProcessingTimeServiceFactory getProcessingTimeServiceFactory() {
            return x -> proxy(ProcessingTimeService.class, Map.of("getCurrentProcessingTime", 0L));
        }

        @Override
        public org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorFactory getMailboxExecutorFactory() {
            return p ->
                    new org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorImpl(
                            mailbox, p, org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor.IMMEDIATE);
        }
    }

    private static Environment environment(Planner.Op op, OperatorSubtaskState restoreFrom, int maxParallelism) {
        ClassLoader cl = DryRun.class.getClassLoader();
        PrioritizedOperatorSubtaskState state =
                restoreFrom == null
                        ? PrioritizedOperatorSubtaskState.emptyNotRestored()
                        : new PrioritizedOperatorSubtaskState.Builder(restoreFrom, Collections.emptyList(), 1L).build();
        Map<String, Object> tsm = new HashMap<>();
        tsm.put("prioritizedOperatorState", state);
        tsm.put("getRestoreCheckpointId", restoreFrom == null ? Optional.empty() : Optional.of(1L));
        tsm.put("getSubtaskJobManagerRestoredState", Optional.empty());
        tsm.put("createLocalRecoveryConfig", LocalRecoveryConfig.BACKUP_AND_RECOVERY_DISABLED);
        JobID job = new JobID();
        JobVertexID vertex = new JobVertexID();
        Configuration conf = new Configuration();
        File tmp = new File(System.getProperty("java.io.tmpdir"));
        Map<String, Object> info = new HashMap<>();
        info.put("getConfiguration", conf);
        info.put("getTmpDirectories", new String[] {tmp.getPath()});
        info.put("getTmpWorkingDirectory", tmp);
        info.put("getTaskManagerExternalAddress", "localhost");
        Map<String, Object> m = new HashMap<>();
        TaskInfo task = new TaskInfoImpl(op.name, maxParallelism, 0, 1, 0);
        m.put("getTaskInfo", task);
        m.put("getJobID", job);
        m.put("getJobVertexId", vertex);
        m.put("getJobInfo", new org.apache.flink.api.common.JobInfoImpl(job, "checked job"));
        m.put("getJobType", org.apache.flink.runtime.jobgraph.JobType.STREAMING);
        m.put("getExecutionId", ExecutionAttemptID.randomId());
        m.put("getExecutionConfig", new ExecutionConfig());
        m.put("getTaskConfiguration", op.vertex.getConfiguration());
        m.put("getJobConfiguration", conf);
        m.put("getTaskManagerInfo", proxy(TaskManagerRuntimeInfo.class, info));
        m.put("getMetricGroup", UnregisteredMetricGroups.createUnregisteredTaskMetricGroup());
        m.put("getUserCodeClassLoader", SimpleUserCodeClassLoader.create(cl));
        // Window operators reserve a buffer from it when they open; the pages are only allocated on use.
        m.put("getMemoryManager", MemoryManager.create(32 * 1024 * 1024, 32 * 1024));
        m.put("getDistributedCacheEntries", Collections.emptyMap());
        m.put("getTaskStateManager", proxy(TaskStateManager.class, tsm));
        m.put("getExternalResourceInfoProvider", ExternalResourceInfoProvider.NO_EXTERNAL_RESOURCES);
        m.put("getAccumulatorRegistry", new AccumulatorRegistry(job, ExecutionAttemptID.randomId()));
        m.put("getTaskKvStateRegistry", new KvStateRegistry().createTaskRegistry(job, vertex));
        return proxy(Environment.class, m);
    }

    /** An interface whose methods return the given values, or null / zero / false. */
    @SuppressWarnings("unchecked")
    static <T> T proxy(Class<T> type, Map<String, Object> values) {
        return (T)
                Proxy.newProxyInstance(
                        DryRun.class.getClassLoader(),
                        new Class<?>[] {type},
                        (self, method, args) -> {
                            if (values.containsKey(method.getName())) {
                                return values.get(method.getName());
                            }
                            switch (method.getName()) {
                                case "equals":
                                    return self == args[0];
                                case "hashCode":
                                    return System.identityHashCode(self);
                                case "toString":
                                    return "proxy of " + type.getSimpleName();
                                default:
                                    return zero(method);
                            }
                        });
    }

    private static Object zero(Method m) {
        Class<?> r = m.getReturnType();
        if (r == Optional.class) {
            return Optional.empty();
        }
        if (!r.isPrimitive() || r == void.class) {
            return null;
        }
        return java.lang.reflect.Array.get(java.lang.reflect.Array.newInstance(r, 1), 0);
    }

    private static sun.misc.Unsafe unsafe() throws Exception {
        Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
        f.setAccessible(true);
        return (sun.misc.Unsafe) f.get(null);
    }

    private static void set(Class<?> c, Object target, String field, Object value) throws Exception {
        Field f = c.getDeclaredField(field);
        // Final fields of an instance made without a constructor.
        unsafe().putObject(target, unsafe().objectFieldOffset(f), value);
    }

    private DryRun() {}
}
