package chk;

import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

/** Short readable text for a serializer snapshot: SQL types where it has them, otherwise class names. */
final class Layout {

    static String of(Object snap) {
        return of(snap, 0);
    }

    private static String of(Object snap, int depth) {
        if (snap == null || depth > 6) {
            return "?";
        }
        String name = snap.getClass().getSimpleName().replaceAll("(Serializer)?Snapshot$", "");
        boolean row = name.startsWith("RowData");
        List<String> parts = new ArrayList<>();
        for (Class<?> c = snap.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (java.lang.reflect.Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                try {
                    f.setAccessible(true);
                    Object v = f.get(snap);
                    if (v == null) {
                        continue;
                    }
                    if (row && !f.getName().equals("types") && !f.getName().equals("fieldNames")) {
                        continue;
                    }
                    if (v instanceof TypeSerializerSnapshot
                            || v.getClass().getSimpleName().equals("NestedSerializersSnapshotDelegate")) {
                        parts.add(of(v, depth + 1));
                    } else if (v.getClass().isArray() && !v.getClass().getComponentType().isPrimitive()) {
                        List<String> l = new ArrayList<>();
                        for (int i = 0; i < Array.getLength(v); i++) {
                            Object e = Array.get(v, i);
                            l.add(e instanceof TypeSerializerSnapshot ? of(e, depth + 1) : String.valueOf(e));
                        }
                        if (!l.isEmpty()) {
                            parts.add((row && f.getName().equals("fieldNames") ? "names" : "") + l);
                        }
                    }
                } catch (Throwable t) {
                    // An unreadable field only shortens the text.
                }
            }
        }
        return parts.isEmpty() ? name : name + "(" + String.join(", ", parts) + ")";
    }

    private Layout() {}
}
