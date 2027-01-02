package org.mqtt4j.mozu;

import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.MatchResult;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.mozu.Audit.Diagnostic;
import org.mqtt4j.mozu.Layout.Edit;
import org.mqtt4j.mozu.Layout.Fix;

import static java.util.Objects.requireNonNull;

/// Resolve the check's line-relative edits against the actual bytes decoded as UTF-8.
/// Keep every existing line ending outside an edit, including a missing final newline.
final class Patch {

    private static final Pattern NEWLINE = Pattern.compile("\\r\\n?|\\n");

    // javac translates escapes before lexing. A delimiter in a different line can turn
    // apparent declarations into text block contents or comments. Even escaped backslashes
    // are treated conservatively here rather than reimplementing Java escape eligibility.
    private static final Pattern UNICODE = Pattern.compile("\\\\u+([0-9a-fA-F]{4})");

    private final String original;
    private final int[] starts;
    private final String newline;

    Patch(String original) {
        this.original = original;
        starts = lineStarts(original);
        Matcher separator = NEWLINE.matcher(original);
        newline = separator.find() ? separator.group() : "\n";
    }

    private static int[] lineStarts(String text) {
        return IntStream.concat(
                IntStream.of(0),
                NEWLINE.matcher(text).results().mapToInt(MatchResult::end)
        ).toArray();
    }

    private int start(Edit edit) {
        return starts[edit.line() - 1] + edit.start();
    }

    private int end(Edit edit) {
        return starts[edit.endLine() - 1] + edit.end();
    }

    private String replacement(Edit edit) {
        return edit.whitespace().replace("\n", newline);
    }

    List<Edit> ordered(Collection<Fix> fixes) {
        return fixes.stream()
                .flatMap(fix -> fix.edits().stream())
                .distinct()
                .sorted(Comparator.comparingInt(this::start))
                .toList();
    }

    String apply(List<Edit> edits) {
        Matcher escapes = UNICODE.matcher(original);
        while (escapes.find()) {
            switch (Integer.parseInt(escapes.group(1), 16)) {
                case '\n', '\r', '"', '\'', '*', '/', '\\' ->
                        throw new IllegalArgumentException("Check the Unicode escape by hand.");
                default -> {}
            }
        }
        var result = new StringBuilder(original);
        int next = original.length();
        for (Edit edit : edits.reversed()) {
            int start = start(edit);
            int end = end(edit);
            if (end > next || start == next || start > end) {
                throw new IllegalArgumentException("Overlapping edits.");
            }
            if (!original.substring(start, end).isBlank() || !edit.whitespace().isBlank()) {
                throw new IllegalArgumentException("A comment or token obstructs the edit.");
            }
            int limit = edit.endLine() < starts.length ? starts[edit.endLine()] : original.length();
            if (original.substring(starts[edit.line() - 1], limit).contains("\\u")) {
                throw new IllegalArgumentException("Check the Unicode escape by hand.");
            }
            result.replace(start, end, replacement(edit));
            next = start;
        }
        return result.toString();
    }

    // Rebase a diagnostic onto the same token, even when an earlier edit split its line.
    // A new violation at another token must not replace a disappearing one in the count.
    Map<Location, Location> match(
            Map<Location, Diagnostic> before,
            Map<Location, Diagnostic> after,
            Collection<Location> fixed,
            List<Edit> edits,
            String updated
    ) {
        var expected = new HashMap<Target, Location>();
        before.forEach((old, diagnostic) -> {
            if (!fixed.contains(old)) {
                Target key = target(old, diagnostic, moved(old, edits));
                if (expected.put(key, old) != null) {
                    throw new IllegalArgumentException("Ambiguous diagnostic after editing.");
                }
            }
        });
        var matches = new HashMap<Location, Location>();
        int[] updatedStarts = lineStarts(updated);
        for (var entry : after.entrySet()) {
            Location found = entry.getKey();
            Diagnostic diagnostic = entry.getValue();
            int offset = offset(updated, updatedStarts, found);
            Location old = expected.remove(target(found, diagnostic, offset));
            if (old == null || requireNonNull(before.get(old)).suppression()
                    != diagnostic.suppression()) {
                String reason = old == null ? diagnostic.message() : "Suppression would change.";
                throw new IllegalArgumentException(
                        "proposed line " + found.line() + " [" + found.rule() + "] " + reason
                );
            }
            matches.put(old, found);
        }
        return matches;
    }

    private record Target(
            String source,
            @Nullable String id,
            String key,
            String message,
            int offset
    ) {}

    private static Target target(Location loc, Diagnostic diagnostic, int offset) {
        return new Target(loc.source(), loc.id(), loc.key(), diagnostic.message(), offset);
    }

    private static int offset(String text, int[] starts, Location location) {
        return location.line() == 0
                ? -1
                : text.offsetByCodePoints(starts[location.line() - 1], location.column());
    }

    private int moved(Location location, List<Edit> edits) {
        int offset = offset(original, starts, location);
        int moved = offset;
        for (Edit edit : edits) {
            if (offset < end(edit)) {
                break;
            }
            moved += replacement(edit).length() - (end(edit) - start(edit));
        }
        return moved;
    }
}
