package testsink;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.types.RowKind;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Sink connector 'capture' for the tests. The tests only plan jobs, so it writes nothing.
 *
 * <p>Changelog mode follows the JDBC and upsert-kafka connectors: with a PRIMARY KEY the sink accepts
 * upserts (no UPDATE_BEFORE); without one it accepts exactly what the query produces.
 */
public class CaptureFactory implements DynamicTableSinkFactory {
    static final ConfigOption<String> DIR = ConfigOptions.key("dir").stringType().noDefaultValue();

    @Override
    public String factoryIdentifier() {
        return "capture";
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(Collections.singletonList(DIR));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Collections.emptySet();
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper h = FactoryUtil.createTableFactoryHelper(this, context);
        h.validate();
        ResolvedSchema s = context.getCatalogTable().getResolvedSchema();
        return new CaptureTableSink(s.getPrimaryKey().isPresent());
    }

    static class CaptureTableSink implements DynamicTableSink {
        private final boolean upsert;

        CaptureTableSink(boolean upsert) {
            this.upsert = upsert;
        }

        @Override
        public ChangelogMode getChangelogMode(ChangelogMode requested) {
            if (!upsert) {
                return requested;
            }
            ChangelogMode.Builder b = ChangelogMode.newBuilder();
            for (RowKind k : requested.getContainedKinds()) {
                if (k != RowKind.UPDATE_BEFORE) {
                    b.addContainedKind(k);
                }
            }
            return b.build();
        }

        @Override
        public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
            return SinkV2Provider.of(new DiscardingSink<>());
        }

        @Override
        public DynamicTableSink copy() {
            return new CaptureTableSink(upsert);
        }

        @Override
        public String asSummaryString() {
            return "capture";
        }
    }
}
