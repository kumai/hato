package org.mqtt4j.mozu;

import java.io.File;

import com.puppycrawl.tools.checkstyle.JavaParser;
import com.puppycrawl.tools.checkstyle.api.CheckstyleException;
import com.puppycrawl.tools.checkstyle.api.DetailAST;
import com.puppycrawl.tools.checkstyle.api.FileContents;
import com.puppycrawl.tools.checkstyle.api.FileText;
import com.puppycrawl.tools.checkstyle.grammar.java.JavaLanguageLexer;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.Token;
import org.jspecify.annotations.Nullable;

import static com.puppycrawl.tools.checkstyle.JavaParser.Options.WITH_COMMENTS;

final class JavaSyntax {

    private JavaSyntax() {}

    static boolean unchanged(File file, String before, String after) throws CheckstyleException {
        var original = new FileText(file, before.lines().toList());
        var updated = new FileText(file, after.lines().toList());
        // Use the raw strings for lexing. Even whitespace inside a text block is significant.
        JavaLanguageLexer left = lexer(original, before);
        JavaLanguageLexer right = lexer(updated, after);
        while (true) {
            Token a = left.nextToken();
            Token b = right.nextToken();
            if (a.getType() != b.getType() || !a.getText().equals(b.getText())) {
                return false;
            }
            if (a.getType() == Token.EOF) {
                break;
            }
        }

        return sameTree(
                JavaParser.parseFileText(original, WITH_COMMENTS),
                JavaParser.parseFileText(updated, WITH_COMMENTS)
        );
    }

    private static JavaLanguageLexer lexer(FileText file, String text) {
        var lexer = new JavaLanguageLexer(CharStreams.fromString(text), true);
        lexer.setCommentListener(new FileContents(file));
        return lexer;
    }

    private static boolean sameTree(@Nullable DetailAST left, @Nullable DetailAST right) {
        while (left != null && right != null) {
            if (left.getType() != right.getType() || !left.getText().equals(right.getText())
                    || !sameTree(left.getFirstChild(), right.getFirstChild())) {
                return false;
            }
            left = left.getNextSibling();
            right = right.getNextSibling();
        }
        return left == null && right == null;
    }
}
