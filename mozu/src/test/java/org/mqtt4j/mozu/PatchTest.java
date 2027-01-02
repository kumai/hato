package org.mqtt4j.mozu;

import java.io.*;
import java.util.*;

import org.junit.jupiter.api.*;

import org.mqtt4j.mozu.Audit.Diagnostic;
import org.mqtt4j.mozu.Layout.Edit;

import static org.assertj.core.api.Assertions.*;

class PatchTest {

    @Test
    void conflicting_edits_or_edits_to_non_whitespace_are_rejected() {
        // Arrange
        var sut = new Patch("abc   xyz");
        var left = new Edit(1, 3, 1, 5, "");
        var right = new Edit(1, 4, 1, 6, " ");
        // Act & Assert
        assertThatIllegalArgumentException().isThrownBy(() -> sut.apply(List.of(left, right)));
        assertThatIllegalArgumentException().isThrownBy(() ->
                sut.apply(List.of(new Edit(1, 2, 1, 4, ""))));
        assertThatIllegalArgumentException().isThrownBy(() ->
                sut.apply(List.of(new Edit(1, 3, 1, 5, "x"))));
    }

    @Test
    void a_new_diagnostic_at_a_different_token_cannot_replace_an_old_one() {
        // Arrange
        var sut = new Patch("first second");
        var old = new Location("file", "Check", null, "key", 1, 0);
        var other = new Location("file", "Check", null, "key", 2, 0);
        // Act & Assert
        assertThatIllegalArgumentException().isThrownBy(() -> sut.match(
                Map.of(old, new Diagnostic(1, "error")),
                Map.of(other, new Diagnostic(1, "error")),
                List.of(),
                List.of(new Edit(1, 5, 1, 6, "\n")),
                "first\nsecond"
        )).withMessageContaining("proposed line 2");
    }

    @Test
    void token_merging_and_changes_inside_literals_or_comments_are_detected() throws Exception {
        var file = new File("Example.java");
        String text = "class Example { int a = - -1; String b = \"a b\"; /* c d */ }";
        assertThat(JavaSyntax.unchanged(file, text, text.replace("- -", "--"))).isFalse();
        assertThat(JavaSyntax.unchanged(file, text, text.replace("a b", "ab"))).isFalse();
        assertThat(JavaSyntax.unchanged(file, text, text.replace("c d", "cd"))).isFalse();
    }
}
