package org.mqtt4j.mozu;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.IntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.puppycrawl.tools.checkstyle.api.DetailAST;
import com.puppycrawl.tools.checkstyle.utils.CheckUtil;

import static com.puppycrawl.tools.checkstyle.api.TokenTypes.COMMA;

/// Report each violation separately, but keep all edits to a declaration together.
final class Layout {

    private static final Pattern COMMENT = Pattern.compile("//[^\n]*|/\\*(?s:.*?)\\*/");

    // Lines are one-based. Columns here are UTF-16 offsets in the original lines.
    record Edit(int line, int start, int endLine, int end, String whitespace) {}

    record Problem(DetailAST node, String detail, List<Edit> edits) {}

    record Fix(List<Location> locations, List<Edit> edits, String reason) {}

    private final IntFunction<String> lines;
    private final List<Problem> problems = new ArrayList<>();
    private String reason = "";

    Layout(IntFunction<String> lines) {
        this.lines = lines;
    }

    List<Problem> problems() {
        return problems;
    }

    Fix fix(List<Location> locations) {
        List<Edit> edits = problems.stream().flatMap(p -> p.edits().stream()).toList();
        return new Fix(locations, edits, reason);
    }

    void inspect(DetailAST declaration, DetailAST open, DetailAST close) {
        DetailAST list = open.getNextSibling();
        if (!list.hasChildren()) {
            report(close, "Keep the empty parentheses together.");
            join(open, close);
            return;
        }

        int base = indent(line(declaration));
        int target = base + 8;
        DetailAST separator = open;
        DetailAST element = list.getFirstChild();
        while (element != null) {
            DetailAST first = CheckUtil.getFirstNode(element);
            DetailAST last = lastNode(element);
            if (place(first, target, "each element")) {
                shiftComments(separator, first, target);
                shiftContinuation(first, last, target - indent(line(first)));
            }

            DetailAST comma = element.getNextSibling();
            if (comma == null) {
                break;
            }
            if (comma.getType() != COMMA) {
                throw new IllegalStateException("Unexpected separator " + comma.getText());
            }
            if (last.getLineNo() != comma.getLineNo() || end(last) != column(comma)) {
                report(comma, "Attach the comma to the preceding element.");
                join(last, comma);
            }
            separator = comma;
            element = comma.getNextSibling();
        }
        place(close, base, "the closing parenthesis");
    }

    private void shiftComments(DetailAST separator, DetailAST first, int target) {
        int depth = column(first);
        if (first.getLineNo() <= separator.getLineNo() + 1 || depth != indent(line(first))) {
            return;
        }
        // Index aligned comment starts by offset. Match the entire gap to distinguish
        // standalone line comments from text inside a trailing block comment.
        String prefix = line(first).substring(0, depth) + "/";
        var gap = new StringBuilder(line(separator).substring(end(separator)));
        var alignedLines = new HashMap<Integer, Integer>();
        for (int number = separator.getLineNo() + 1; number < first.getLineNo(); number++) {
            String text = lines.apply(number - 1);
            gap.append('\n');
            if (text.startsWith(prefix)) {
                alignedLines.put(gap.length() + depth, number);
            }
            gap.append(text);
        }
        Matcher comments = COMMENT.matcher(gap);
        while (comments.find()) {
            Integer number = alignedLines.get(comments.start());
            if (number == null) {
                continue;
            }
            if (comments.group().startsWith("/*")) {
                reason = "Keep the element with its aligned block comment.";
                return;
            }
            edit(new Edit(number, 0, number, depth, " ".repeat(target)));
        }
    }

    private void report(DetailAST node, String detail) {
        problems.add(new Problem(node, detail, new ArrayList<>()));
    }

    private void edit(Edit edit) {
        problems.getLast().edits().add(edit);
    }

    private boolean place(DetailAST node, int depth, String what) {
        String before = line(node).substring(0, column(node));
        String spaces = " ".repeat(depth);
        if (before.equals(spaces)) {
            return false;
        }

        int number = node.getLineNo();
        String prefix = before.stripTrailing();
        String actual = prefix.isEmpty() ? "found " + before.length() : "found preceding text";
        report(
                node,
                "Start " + what + " on a new line with " + depth + " spaces (" + actual + ")."
        );
        if (prefix.endsWith("*/")) {
            reason = "Place the adjacent comment by hand.";
        }
        String replacement = prefix.isEmpty() ? spaces : "\n" + spaces;
        edit(new Edit(number, prefix.length(), number, before.length(), replacement));
        return true;
    }

    private void shiftContinuation(DetailAST first, DetailAST last, int delta) {
        if (delta == 0) {
            return;
        }

        for (int number = first.getLineNo() + 1; number <= last.getLineNo(); number++) {
            String line = lines.apply(number - 1);
            if (!line.isBlank()) {
                int old = indent(line);
                if (old + delta < 0) {
                    reason = "Cannot preserve relative indentation inside the element.";
                    return;
                }
                edit(new Edit(number, 0, number, old, " ".repeat(old + delta)));
            }
        }
    }

    private void join(DetailAST left, DetailAST right) {
        edit(new Edit(left.getLineNo(), end(left), right.getLineNo(), column(right), ""));
    }

    private String line(DetailAST node) {
        return lines.apply(node.getLineNo() - 1);
    }

    private int column(DetailAST node) {
        return line(node).offsetByCodePoints(0, node.getColumnNo());
    }

    private int end(DetailAST node) {
        return column(node) + node.getText().length();
    }

    private static int indent(String line) {
        return line.length() - line.stripLeading().length();
    }

    // For example, the brackets in "int values[]" are under TYPE, before IDENT in the tree.
    private static DetailAST lastNode(DetailAST node) {
        DetailAST last = node;
        for (DetailAST child = node.getFirstChild();
                child != null;
                child = child.getNextSibling()
        ) {
            DetailAST candidate = lastNode(child);
            if (CheckUtil.isBeforeInSource(last, candidate)) {
                last = candidate;
            }
        }
        return last;
    }
}
