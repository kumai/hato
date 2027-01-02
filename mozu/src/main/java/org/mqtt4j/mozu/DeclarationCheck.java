package org.mqtt4j.mozu;

import java.util.ArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import com.puppycrawl.tools.checkstyle.api.AbstractCheck;
import com.puppycrawl.tools.checkstyle.api.DetailAST;
import com.puppycrawl.tools.checkstyle.utils.CommonUtil;
import org.jspecify.annotations.Nullable;

import org.mqtt4j.mozu.Layout.Edit;
import org.mqtt4j.mozu.Layout.Fix;
import org.mqtt4j.mozu.Layout.Problem;

import static com.puppycrawl.tools.checkstyle.api.TokenTypes.LPAREN;
import static com.puppycrawl.tools.checkstyle.api.TokenTypes.RPAREN;

abstract class DeclarationCheck extends AbstractCheck {

    private static final String KEY = "declaration.layout";

    private final int token;
    final String description;
    private @Nullable Consumer<Fix> collector;
    private @Nullable BiConsumer<Location, Location> probe;

    DeclarationCheck(int token, String description) {
        this.token = token;
        this.description = description;
    }

    void collectWith(Consumer<Fix> collector) {
        this.collector = collector;
    }

    void probeWith(BiConsumer<Location, Location> probe) {
        this.probe = probe;
    }

    @Override
    public final int[] getDefaultTokens() {
        return getRequiredTokens();
    }

    @Override
    public final int[] getAcceptableTokens() {
        return getRequiredTokens();
    }

    @Override
    public final int[] getRequiredTokens() {
        return new int[] {token};
    }

    @Override
    public final void visitToken(DetailAST declaration) {
        DetailAST open = declaration.findFirstToken(LPAREN);
        DetailAST close = declaration.findFirstToken(RPAREN);
        if (open == null || close == null || open.getLineNo() == close.getLineNo()) {
            return;
        }

        // PARAMETERS and RECORD_COMPONENTS are both the sibling between the parentheses.
        var layout = new Layout(this::getLine);
        layout.inspect(declaration, open, close);
        if (layout.problems().isEmpty()) {
            return;
        }

        var locations = new ArrayList<Location>();
        for (Problem problem : layout.problems()) {
            DetailAST node = problem.node();
            Location location = location(node.getLineNo(), node.getColumnNo());
            locations.add(location);
            if (probe == null) {
                log(node, KEY, description, problem.detail());
            } else {
                probeEdits(location, problem, probe);
            }
        }
        if (collector != null) {
            collector.accept(layout.fix(locations));
        }
    }

    private Location location(int line, int column) {
        return new Location(getFilePath(), getClass().getName(), getId(), KEY, line, column);
    }

    // A private pass asks the configured filters about the whitespace itself, including
    // continuation lines and line joins. These events never appear in the public audit.
    private void probeEdits(
            Location location,
            Problem problem,
            BiConsumer<Location, Location> collect
    ) {
        for (Edit edit : problem.edits()) {
            for (int line = edit.line(); line <= edit.endLine(); line++) {
                String text = getLine(line - 1);
                int start = line == edit.line() ? edit.start() : 0;
                int end = line == edit.endLine() ? edit.end() : text.length();
                if (!text.substring(start, end).isBlank()) {
                    continue; // Patch always rejects a join across a comment or token.
                }
                int first = text.codePointCount(0, start);
                int last = text.codePointCount(0, end);
                for (int column = first; column <= last; column++) {
                    log(line, column, KEY, description, problem.detail());
                    // Unlike log(DetailAST, ...), this overload stores the display column.
                    int display = CommonUtil.lengthExpandedTabs(text, column, getTabWidth()) + 1;
                    collect.accept(location, location(line, display));
                }
            }
        }
    }
}
