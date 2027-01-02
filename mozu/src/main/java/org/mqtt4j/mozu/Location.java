package org.mqtt4j.mozu;

import com.puppycrawl.tools.checkstyle.api.AuditEvent;
import com.puppycrawl.tools.checkstyle.api.Violation;
import org.jspecify.annotations.Nullable;

/// AST diagnostics use the raw code point column on both sides of the Checkstyle filters.
record Location(
        String file,
        String source,
        @Nullable String id,
        String key,
        int line,
        int column
) {
    static Location of(String file, AuditEvent event) {
        Violation violation = event.getViolation();
        return new Location(
                file,
                event.getSourceName(),
                event.getModuleId(),
                violation.getKey(),
                event.getLine(),
                violation.getColumnCharIndex()
        );
    }

    String rule() {
        return name(source, id);
    }

    static String name(String source, @Nullable String id) {
        return id == null
                ? source.substring(source.lastIndexOf('.') + 1).replaceFirst("Check$", "")
                : id;
    }
}
