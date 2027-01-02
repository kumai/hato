package org.mqtt4j.mozu;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.puppycrawl.tools.checkstyle.api.CheckstyleException;
import com.puppycrawl.tools.checkstyle.api.Configuration;

import org.mqtt4j.mozu.Audit.Diagnostic;
import org.mqtt4j.mozu.Layout.Edit;
import org.mqtt4j.mozu.Layout.Fix;

import static java.util.Objects.requireNonNull;

/// The source, reported violations and selected fixes must all describe the same revision.
record Revision(String text, Map<Location, Diagnostic> reports, List<Fix> fixes) {

    String format(
            Path file,
            Path relative,
            Configuration configuration,
            Set<String> rules,
            boolean includeManual,
            PrintStream out
    ) throws IOException, CheckstyleException {
        if (reports.isEmpty()) {
            return text;
        }
        // Compose the same matches that verified each edit. A missing entry means the
        // original finding disappeared. No intermediate revision is shown to the user.
        var positions = new HashMap<Location, Location>();
        reports.keySet().forEach(location -> positions.put(location, location));
        var skipped = new HashMap<Location, String>();
        Revision current = this;
        if (!fixes.isEmpty()) {
            try (var preview = new PreviewFile(file, relative)) {
                // Each accepted pass removes at least one finding and may not introduce any.
                while (!current.fixes.isEmpty()) {
                    Revision next = current.pass(
                            file,
                            preview,
                            configuration,
                            rules,
                            positions,
                            skipped
                    );
                    if (next == current) {
                        break;
                    }
                    current = next;
                }
            }
        }
        var selected = new HashSet<Location>();
        fixes.forEach(fix -> selected.addAll(fix.locations()));
        for (var entry : reports.entrySet()) {
            Location original = entry.getKey();
            Diagnostic report = entry.getValue();
            Location remaining = positions.get(original);
            if (!report.visible()) {
                continue;
            }
            if (!selected.contains(original) && (!includeManual || remaining == null)) {
                continue;
            }
            String message = relative + ":" + position(original, report)
                    + " [" + original.rule() + "] " + report.message();
            if (remaining != null) {
                Diagnostic result = requireNonNull(current.reports.get(remaining));
                if (original.line() != remaining.line() || report.column() != result.column()) {
                    message += " (after formatting: line " + position(remaining, result) + ")";
                }
                String reason = skipped.get(remaining);
                message += reason == null ? " (manual)" : " (skipped: " + reason + ")";
            }
            out.println(message);
        }
        return current.text;
    }

    private Revision pass(
            Path file,
            PreviewFile preview,
            Configuration configuration,
            Set<String> rules,
            Map<Location, Location> positions,
            Map<Location, String> skipped
    ) throws IOException, CheckstyleException {
        var patch = new Patch(text);
        var eligible = new ArrayList<Fix>();
        for (Fix fix : fixes) {
            if (fix.reason().isEmpty()) {
                eligible.add(fix);
            } else {
                fix.locations().forEach(location -> skipped.put(location, fix.reason()));
            }
        }

        // Try the whole file first. Only on failure isolate individual declarations,
        // then recompute the remaining edits from the new tree. Repeated failures can
        // cost quadratic time. Bisect the groups if large migrations hit that limit.
        var groups = new ArrayList<List<Fix>>();
        if (!eligible.isEmpty()) {
            groups.add(eligible);
        }
        if (eligible.size() > 1) {
            eligible.forEach(fix -> groups.add(List.of(fix)));
        }

        for (List<Fix> group : groups) {
            List<Location> fixed = group.stream().flatMap(fix -> fix.locations().stream()).toList();
            try {
                List<Edit> edits = patch.ordered(group);
                String updated = patch.apply(edits);
                if (!JavaSyntax.unchanged(file.toFile(), text, updated)) {
                    throw new IllegalArgumentException("Tokens, comments or syntax would change.");
                }
                Files.writeString(preview.toPath(), updated);
                try (var audit = new Audit(configuration)) {
                    audit.process(List.of(preview));
                    Map<Location, Diagnostic> after = audit.reports(file);
                    List<Fix> remaining = audit.selected(file, rules);
                    Map<Location, Location> matches = patch.match(
                            reports,
                            after,
                            fixed,
                            edits,
                            updated
                    );
                    if (!audit.checked(file) || remaining.size() >= fixes.size()) {
                        throw new IllegalArgumentException("Could not verify the fix.");
                    }
                    positions.values().removeIf(location -> !matches.containsKey(location));
                    positions.replaceAll((_, location) -> requireNonNull(matches.get(location)));
                    skipped.clear();
                    return new Revision(updated, after, remaining);
                }
            } catch (IllegalArgumentException | CheckstyleException e) {
                String reason = String.valueOf(e.getMessage());
                fixed.forEach(location -> skipped.put(location, reason));
            }
        }

        return this;
    }

    private static String position(Location location, Diagnostic report) {
        String column = report.column() > 0 ? ":" + report.column() : "";
        return location.line() + column;
    }
}
