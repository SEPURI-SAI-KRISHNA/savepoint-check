package chk;

import org.apache.flink.table.functions.ScalarFunction;

/** Two user functions for the tests: same signature, other behaviour. */
public final class ExampleFunctions {
    public static class Tidy extends ScalarFunction {
        public Long eval(Long x) {
            return x;
        }
    }

    public static class Tidy2 extends ScalarFunction {
        public Long eval(Long x) {
            return x == null ? 0L : x;
        }
    }
}
