package org.mqtt4j.mozu;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.regex.*;

import com.puppycrawl.tools.checkstyle.api.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.*;
import org.junit.jupiter.params.provider.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class JavaFormatterTest {

    private static final String RULES = """
            <module name="RecordComponents"/>
            <module name="ConstructorParameters"/>
            <module name="MethodParameters"/>
            """;

    private static final String CUSTOMER = """
            package sample;
            record CustomerInformation(
                    String id, String firstName, String lastName, int age, String phoneNumber
            ) {}
            """;

    private static final String EXPECTED = """
            package sample;
            record CustomerInformation(
                    String id,
                    String firstName,
                    String lastName,
                    int age,
                    String phoneNumber
            ) {}
            """;

    Path directory;

    @BeforeEach
    void useTheRealPathAsTheBuildDoes(@TempDir Path temporary) throws IOException {
        directory = temporary.toRealPath();
    }

    @Test
    void a_preview_shows_exactly_what_apply_writes_and_a_second_pass_is_empty() throws Exception {
        // Arrange
        Path file = source("CustomerInformation", CUSTOMER);
        Configuration config = config(RULES, "");
        // Act
        String preview = run(config, List.of(file), false);
        // Assert
        assertThat(file).hasContent(CUSTOMER);
        assertThat(preview).contains("CustomerInformation.java:3:20 [RecordComponents]", """
                @@ -3,1 +3,5 @@
                -        String id, String firstName, String lastName, int age, String phoneNumber
                +        String id,
                +        String firstName,
                +        String lastName,
                +        int age,
                +        String phoneNumber
                """);
        assertThat(run(config, List.of(file), true)).startsWith(preview);
        assertThat(file).hasContent(EXPECTED);
        assertThat(run(config, List.of(file), true)).contains("Changes in 0.").doesNotContain("@@");
    }

    @Test
    void only_direct_parameters_move_and_nested_lines_keep_their_indent() throws Exception {
        // Arrange
        Path file = source("Sample", """
                package sample;
                record Sample(
                    @Tag(values = {"a", "b"}) String name, java.util.Map<String, Integer> values
                ) {
                    Sample {}
                    Sample(int a, int b
                    ) { this("a", null); }
                    void update(Sample this,
                        Map<
                                String,
                                Integer
                        >[] counts, String... rest) throws Exception {}
                    void empty(
                    ) {}
                }
                """);
        // Act
        run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(file).hasContent("""
                package sample;
                record Sample(
                        @Tag(values = {"a", "b"}) String name,
                        java.util.Map<String, Integer> values
                ) {
                    Sample {}
                    Sample(
                            int a,
                            int b
                    ) { this("a", null); }
                    void update(
                            Sample this,
                            Map<
                                    String,
                                    Integer
                            >[] counts,
                            String... rest
                    ) throws Exception {}
                    void empty() {}
                }
                """);
    }

    @Test
    void a_line_break_inside_an_annotation_alone_triggers_the_outer_layout() throws Exception {
        // Arrange
        Path file = source("Example", """
                package sample;
                record Example(@Pair(
                        a = 1, b = 2
                ) int value) {}
                """);
        // Act
        run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(file).hasContent("""
                package sample;
                record Example(
                        @Pair(
                                a = 1, b = 2
                        ) int value
                ) {}
                """);
    }

    @Test
    void valid_breaks_blank_lines_and_comments_are_preserved_and_calls_are_out_of_scope()
            throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                        int a, // kept

                        // also kept
                        int b
                ) {
                    Example {}
                    void run(int n)
                            throws Exception {
                        call(a,
                                b);
                    }
                    void test(
                            int i
                    ) {}
                }
                """;
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true)).contains("Changes in 0.");
        assertThat(file).hasContent(input);
    }

    @Test
    void rule_names_come_from_the_configured_instances_and_ids() throws Exception {
        // Arrange
        Configuration config = config("""
                <module name="MethodParametersCheck"/>
                <module name="org.mqtt4j.mozu.ConstructorParametersCheck"/>
                <module name="RecordComponents">
                    <property name="id" value="Header"/>
                    <property name="severity" value="warning"/>
                </module>
                """, "");
        Path file = source("CustomerInformation", CUSTOMER);
        // Act & Assert
        try (var sut = new Audit(config)) {
            assertThat(sut.rules(List.of()))
                    .containsOnlyKeys("Header", "MethodParameters", "ConstructorParameters");
        }
        assertThat(run(config, List.of(file), true, "Header", "Header")).contains("[Header]");
        assertThat(file).hasContent(EXPECTED);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Missing", "MethodParameters", "PackageDeclaration", "Header"})
    void invalid_rule_selection_stops_the_whole_run_before_writing(String invalid)
            throws Exception {
        // Arrange
        Path file = source("CustomerInformation", CUSTOMER);
        Configuration config = config("""
                <module name="RecordComponents"/>
                <module name="MethodParameters"><property name="severity" value="ignore"/></module>
                <module name="ConstructorParameters"><property name="id" value="Header"/></module>
                <module name="ConstructorParameters"><property name="id" value="Header"/></module>
                """, "");
        // Act & Assert
        assertThatIllegalArgumentException().isThrownBy(() ->
                run(config, List.of(file), true, "RecordComponents", invalid));
        assertThat(file).hasContent(CUSTOMER);
    }

    @Test
    void only_reported_findings_for_the_requested_ids_are_fixed() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Sample {
                    Sample(
                    ) {}
                    void first(
                    ) {}
                    void second(
                    ) {}
                }
                """;
        Path file = source("Sample", input);
        Path other = source("Other", input.replace("Sample", "Other"));
        Configuration config = config("""
                <module name="ConstructorParameters"/>
                <module name="MethodParameters"><property name="id" value="one"/></module>
                <module name="MethodParameters"><property name="id" value="two"/></module>
                """, """
                <module name="SuppressionSingleFilter">
                    <property name="files" value="Sample.java$"/>
                    <property name="id" value="one"/>
                    <property name="lines" value="6"/>
                </module>
                """);
        // Act
        String result = run(config, List.of(file, other), true, "one");
        // Assert
        assertThat(result).contains("Sample.java:8:5 [one]", "Other.java:6:5 [one]");
        assertThat(file).hasContent(input.replace("second(\n    )", "second()"));
        assertThat(other).content().contains("first()", "second()", "Other(\n    )");
    }

    @Test
    void the_original_absolute_path_still_controls_suppression_during_reinspection()
            throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void ignored(
                    ) {}
                    void selected(
                    ) {}
                }
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, """
                <module name="SuppressionSingleFilter">
                    <property name="files" value="^%s$"/>
                    <property name="checks" value="MethodParameters"/>
                    <property name="lines" value="4"/>
                </module>
                """.formatted(Pattern.quote(file.toString())));
        // Act
        run(config, List.of(file), true);
        // Assert
        assertThat(file).hasContent(input.replace("selected(\n    )", "selected()"));
    }

    @Test
    void moving_a_suppressed_diagnostic_to_an_unsuppressed_line_is_unsafe() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void first(
                    ) {}
                    void ignored(
                    ) {}
                }
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, """
                <module name="SuppressionSingleFilter">
                    <property name="checks" value="MethodParameters"/>
                    <property name="lines" value="6"/>
                </module>
                """);
        // Act & Assert
        assertThat(run(config, List.of(file), true))
                .contains("skipped", "proposed line 5 [MethodParameters]");
        assertThat(file).hasContent(input);
    }

    @Test
    void an_unrelated_existing_violation_can_move_with_its_token() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                        int a, int b
                ) {
                    void leftAlone(
                    ) {}
                }
                """;
        Path file = source("Example", input);
        // Act
        run(config(RULES, ""), List.of(file), true, "RecordComponents");
        // Assert
        assertThat(file).hasContent(input.replace("a, int", "a,\n        int"));
    }

    @Test
    void the_writer_chooses_the_first_break_of_a_long_single_line() throws Exception {
        // Arrange
        String input = "package sample;\nrecord Example(String " + "a".repeat(90) + ") {}";
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true))
                .contains("[LineLength]", "(manual)", "Changes in 0.");
        assertThat(file).hasContent(input);
    }

    @Test
    void invalid_java_prevents_writes_to_all_files() throws Exception {
        // Arrange
        Path first = source("CustomerInformation", CUSTOMER);
        Path invalid = source("Bad", "class Bad(}");
        Configuration config = config(RULES, "");
        // Act & Assert
        assertThatThrownBy(() -> run(config, List.of(first, invalid), true))
                .isInstanceOf(CheckstyleException.class);
        assertThat(first).hasContent(CUSTOMER);
    }

    @Test
    void supplementary_characters_tabs_crlf_and_a_missing_final_newline_keep_their_offsets()
            throws Exception {
        // Arrange
        String input = "package sample;\r\nrecord Example(\r\n\t@Tag(\"😀\") int a, int b) {}";
        Path file = source("Example", input);
        // Act
        run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(Files.readString(file)).isEqualTo("""
                package sample;
                record Example(
                        @Tag("😀") int a,
                        int b
                ) {}""".replace("\n", "\r\n"));
    }

    @Test
    void a_comma_belongs_to_the_end_of_the_previous_parameter() throws Exception {
        // Arrange
        Path file = source("Example", """
                package sample;
                class Example {
                    void example(
                            int a[]
                            , int b
                      ) {}
                }
                """);
        // Act
        run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(file).hasContent("""
                package sample;
                class Example {
                    void example(
                            int a[],
                            int b
                    ) {}
                }
                """);
    }

    @Test
    void one_long_line_does_not_stop_an_independent_fix_in_the_same_file() throws Exception {
        // Arrange
        String fits = "a".repeat(84);
        String over = fits + "b";
        String input = """
                package sample;
                class Example {
                    void first(
                        int %s
                    ) {}
                    void second(
                        int %s
                    ) {}
                }
                """.formatted(fits, over);
        Path file = source("Example", input);
        // Act
        String result = run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(result).contains("skipped", "[LineLength]", "101");
        assertThat(file).hasContent(input.replace("int " + fits + "\n", "    int " + fits + "\n"));
        assertThat(run(config(RULES, ""), List.of(file), true)).contains("Changes in 0.");
    }

    @ParameterizedTest
    @ValueSource(strings = {"// id", "/// id", "// id /* still a line comment */"})
    void aligned_line_comments_move_with_the_element(String comment) throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    %s
                    String id
                ) {}
                """.formatted(comment).replace("\n", "\r\n");
        Path file = source("Example", input);
        Configuration config = config(RULES, "");
        // Act
        String preview = run(config, List.of(file), false);
        // Assert
        assertThat(Files.readString(file)).isEqualTo(input);
        assertThat(preview).containsOnlyOnce("[RecordComponents]")
                .contains("Example.java:4:5", "+        " + comment)
                .doesNotContain("skipped");
        assertThat(run(config, List.of(file), true)).startsWith(preview);
        assertThat(Files.readString(file)).isEqualTo(input.replace("\n    ", "\n        "));
        assertThat(run(config, List.of(file), true)).contains("Changes in 0.");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "/* id */",
            "/* id\n     * number */",
            "/* id\n\n     * number */",
            "// group\n    /* id */\n"
    })
    void an_aligned_block_comment_protects_the_whole_declaration(String comment) throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    %s
                    String id, int n
                ) {
                    void independent(
                    ) {}
                }
                """.formatted(comment);
        Path file = source("Example", input);
        Configuration config = config(RULES, "");
        // Act
        String preview = run(config, List.of(file), false);
        // Assert
        assertThat(preview).contains("[RecordComponents]", "skipped", "aligned block comment");
        assertThat(run(config, List.of(file), true)).startsWith(preview);
        assertThat(file).hasContent(input.replace("independent(\n    )", "independent()"));
        assertThat(run(config, List.of(file), true)).contains("Changes in 0.");
    }

    @Test
    void line_comments_follow_later_parameters_in_either_direction() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    Example(int a, // first
                        // second
                        // explanation
                        int b
                    ) {}
                    void run(
                            int c,
                                // explanation
                                int d
                    ) {}
                }
                """;
        Path file = source("Example", input);
        // Act
        String result = run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(result).contains("[ConstructorParameters]", "[MethodParameters]")
                .doesNotContain("skipped");
        assertThat(file).hasContent("""
                package sample;
                class Example {
                    Example(
                            int a, // first
                            // second
                            // explanation
                            int b
                    ) {}
                    void run(
                            int c,
                            // explanation
                            int d
                    ) {}
                }
                """);
    }

    @Test
    void only_aligned_line_comments_move_even_across_blank_lines() throws Exception {
        // Arrange
        Path file = source("Example", """
                package sample;
                record Example(
                    // group

                    int a, // trailing
                    int b,
                        // already at the target depth
                      // different depth
                    int c,
                    // the next element needs no change
                        int d, int e, /* trailing
                    // inside the block */
                    // outside the block
                    int f
                ) {}
                """);
        // Act
        String result = run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(result).doesNotContain("skipped");
        assertThat(file).hasContent("""
                package sample;
                record Example(
                        // group

                        int a, // trailing
                        int b,
                        // already at the target depth
                      // different depth
                        int c,
                    // the next element needs no change
                        int d,
                        int e, /* trailing
                    // inside the block */
                        // outside the block
                        int f
                ) {}
                """);
    }

    @Test
    void suppressing_only_the_comment_line_protects_the_declaration() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    // id

                    String id, int n
                ) {}
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("RecordComponents", 3));
        // Act
        String result = run(config, List.of(file), true);
        // Assert
        assertThat(result).contains("Example.java:5:5", "skipped", "suppressed")
                .doesNotContain("Example.java:3:");
        assertThat(file).hasContent(input);
    }

    @Test
    void shifting_a_comment_past_the_line_limit_is_unsafe() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    // %s
                    String id
                ) {}
                """.formatted("x".repeat(90));
        Path file = source("Example", input);
        // Act
        String result = run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(result).contains("skipped", "proposed line 3 [LineLength]", "101");
        assertThat(file).hasContent(input);
    }

    @Test
    void a_comment_in_empty_parentheses_is_never_removed() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void example(
                            // keep
                    ) {}
                }
                """;
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true)).contains("skipped", "comment");
        assertThat(file).hasContent(input);
    }

    @Test
    void changing_a_text_block_inside_an_annotation_is_unsafe() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    @Tag(\"""
                        body
                        \""") String name
                ) {}
                """;
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true)).contains("skipped", "Tokens");
        assertThat(file).hasContent(input);
    }

    @Test
    void a_unicode_escape_at_an_edit_is_left_for_manual_review() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                        @Tag("\\u0061") int a, int b
                ) {}
                """;
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true)).contains("skipped", "Unicode");
        assertThat(file).hasContent(input);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\\u000a", "\\uuu000D"})
    void an_escape_outside_the_edit_can_hide_a_text_block_from_checkstyle(String escape)
            throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    // %s static String value = \"""
                    void method(
                            int a, int b
                    ) {}
                    //\""";
                }
                """.formatted(escape);
        Path file = source("Example", input);
        // Act & Assert
        assertThat(run(config(RULES, ""), List.of(file), true))
                .contains("[MethodParameters]", "skipped", "Unicode");
        assertThat(file).hasContent(input);
    }

    @Test
    void unrelated_unicode_test_data_does_not_block_a_safe_edit() throws Exception {
        // Arrange
        String data = "// \\uD800\n";
        Path file = source("CustomerInformation", data + CUSTOMER);
        // Act
        run(config(RULES, ""), List.of(file), true);
        // Assert
        assertThat(file).hasContent(data + EXPECTED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void only_visible_violations_are_reported_and_a_partial_declaration_is_skipped(
            boolean suppressFirst
    ) throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void partial(
                            %s
                            int a, int b,
                            %s
                            int c, int d
                            // CHECKSTYLE:ON
                    ) {}
                    void independent(
                    ) {}
                }
                """.formatted(
                suppressFirst ? "// CHECKSTYLE:OFF" : "// start",
                suppressFirst ? "// CHECKSTYLE:ON" : "// CHECKSTYLE:OFF"
        );
        Path file = source("Example", input);
        Configuration config = config(RULES + "<module name=\"SuppressionCommentFilter\"/>", "");
        // Act
        String result = run(config, List.of(file), true);
        // Assert
        assertThat(result)
                .contains("Example.java:" + (suppressFirst ? 7 : 5) + ":20 [MethodParameters]")
                .contains("skipped", "suppressed")
                .doesNotContain("Example.java:" + (suppressFirst ? 5 : 7) + ":");
        assertThat(file).hasContent(input.replace("independent(\n    )", "independent()"));
        assertThat(run(config, List.of(file), true)).contains("Changes in 0.");
    }

    @Test
    void each_element_comma_and_closing_parenthesis_has_its_own_diagnostic() throws Exception {
        // Arrange
        Path file = source("Example", """
                package sample;
                record Example(int a
                        , int b) {}
                """);
        // Act
        String result = run(config(RULES, ""), List.of(file), false);
        // Assert
        assertThat(result).contains(
                "Example.java:2:16 [RecordComponents]",
                "Example.java:3:9 [RecordComponents]",
                "Example.java:3:11 [RecordComponents]",
                "Example.java:3:16 [RecordComponents]"
        );
    }

    @Test
    void suppression_of_a_continuation_line_also_protects_its_indent() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    Map<
                            String,
                            Integer
                    > values
                ) {}
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("RecordComponents", 4));
        // Act
        String result = run(config, List.of(file), true);
        // Assert
        assertThat(result).contains("Example.java:3:5", "skipped", "suppressed")
                .doesNotContain("Example.java:4:");
        assertThat(file).hasContent(input);
    }

    @Test
    void joining_lines_must_not_delete_suppressed_whitespace() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(

                ) {}
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("RecordComponents", 3));
        // Act & Assert
        assertThat(run(config, List.of(file), true)).contains("skipped", "suppressed");
        assertThat(file).hasContent(input);
    }

    @Test
    void a_column_suppression_in_the_middle_of_an_edit_blocks_the_declaration() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    int a, int b
                ) {}
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, """
                <module name="SuppressionSingleFilter">
                    <property name="checks" value="RecordComponents"/>
                    <property name="columns" value="2"/>
                </module>
                """);
        // Act & Assert
        assertThat(run(config, List.of(file), true)).contains("skipped", "suppressed");
        assertThat(file).hasContent(input);
    }

    @Test
    void moving_another_declaration_into_a_suppression_is_unsafe() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void first(
                            int x, int y
                    ) {}
                    void second(/* keep */ int a,
                            int b
                    ) {}
                }
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("MethodParameters", 7));
        // Act & Assert
        assertThat(run(config, List.of(file), true))
                .contains("skipped", "proposed line 7 [MethodParameters]", "Example.java:6:");
        assertThat(file).hasContent(input);
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 9})
    void suppression_state_of_an_unselected_external_check_must_be_preserved(int line)
            throws Exception {
        // Arrange
        String input = CUSTOMER + "// " + "a".repeat(100) + "\n";
        Path file = source("CustomerInformation", input);
        Configuration config = config(RULES, suppress("LineLength", line));
        // Act & Assert
        assertThat(run(config, List.of(file), true, "RecordComponents"))
                .contains("skipped", "proposed line 9 [LineLength]");
        assertThat(file).hasContent(input);
    }

    @Test
    void an_earlier_fix_cannot_move_a_protected_line_join_out_of_suppression() throws Exception {
        // Arrange
        String input = """
                package sample;
                class Example {
                    void first(
                            int a, int b, int c, int d
                    ) {}
                    void second(

                    ) {}
                }
                """;
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("MethodParameters", 7));
        // Act & Assert
        assertThat(run(config, List.of(file), true))
                .contains("skipped", "Suppression would change.", "Changes in 0.");
        assertThat(file).hasContent(input);
    }

    @Test
    void a_new_suppressed_violation_is_also_rejected() throws Exception {
        // Arrange
        String input = """
                package sample;
                record Example(
                    int %s
                ) {}
                """.formatted("a".repeat(90));
        Path file = source("Example", input);
        Configuration config = config(RULES, suppress("LineLength", 3));
        // Act & Assert
        assertThat(run(config, List.of(file), true))
                .contains("skipped", "proposed line 3 [LineLength]");
        assertThat(file).hasContent(input);
    }

    @Test
    void a_suppressed_finding_can_disappear_when_the_underlying_problem_is_fixed()
            throws Exception {
        // Arrange
        String name = "name".repeat(10);
        Path file = source("CustomerInformation", CUSTOMER.replace("id", name));
        Configuration config = config(RULES, suppress("LineLength", 3));
        // Act
        String result = run(config, List.of(file), true);
        // Assert
        assertThat(result).contains("Changes in 1.").doesNotContain("[LineLength]", "skipped");
        assertThat(file).hasContent(EXPECTED.replace("id", name));
    }

    @Test
    void a_checker_basedir_preserves_path_matching_in_both_passes() throws Exception {
        // Arrange
        Path file = source("CustomerInformation", CUSTOMER);
        String properties = "<property name=\"basedir\" value=\"%s\"/>".formatted(directory);
        Configuration config = config(RULES, "", properties);
        // Act
        String result = run(config, List.of(file), true);
        // Assert
        assertThat(result).contains("Checked 1 Java files", "CustomerInformation.java:3:20");
        assertThat(file).hasContent(EXPECTED);
    }

    @Test
    void a_path_excluded_by_checkstyle_invalidates_the_whole_request() throws Exception {
        // Arrange
        Path file = source("CustomerInformation", CUSTOMER);
        Path excluded = source("Data", CUSTOMER);
        Configuration config = config(RULES, """
                <module name="BeforeExecutionExclusionFileFilter">
                    <property name="fileNamePattern" value="Data.java$"/>
                </module>
                """);
        // Act & Assert
        assertThatIllegalArgumentException()
                .isThrownBy(() -> run(config, List.of(file, excluded), true))
                .withMessageContaining("Data.java");
        assertThat(file).hasContent(CUSTOMER);
        assertThat(excluded).hasContent(CUSTOMER);
    }

    @Test
    void multiple_passes_report_original_positions_and_label_other_revisions() throws Exception {
        // Arrange
        String input = """
                package sample;

                class Mixed {
                    void first(
                            int a, int b, int c
                    ) {}

                    void longLine(
                 int p, int %s
                    ) {}
                    void last(
                            int x, int y
                    ) {}
                }
                // %s
                """.formatted("a".repeat(85), "z".repeat(100));
        Path file = source("Mixed", input);
        Configuration config = config(RULES, "");
        // Act
        String preview = run(config, List.of(file), false);
        // Assert
        assertThat(file).hasContent(input);
        assertThat(preview).contains(
                "Mixed.java:5:20 [MethodParameters]",
                "Mixed.java:12:20 [MethodParameters]",
                "Mixed.java:9:2 [MethodParameters]",
                "Mixed.java:9:9 [MethodParameters]",
                "after formatting: line 11",
                "proposed line 12 [LineLength]",
                "Mixed.java:15 [LineLength]",
                "after formatting: line 18",
                "@@ -12,1 +14,2 @@"
        ).doesNotContain("Mixed.java:14:", "Mixed.java:11:");
        assertThat(run(config, List.of(file), true)).startsWith(preview);
        String expected = input
                .replace("int a, int b, int c", "int a,\n            int b,\n            int c")
                .replace("int x, int y", "int x,\n            int y");
        assertThat(file).hasContent(expected);
        assertThat(run(config, List.of(file), true))
                .contains("Mixed.java:11:2", "Mixed.java:18 [LineLength]", "Changes in 0.")
                .doesNotContain("after formatting:");
    }

    @Test
    void manual_findings_show_both_positions_and_omit_resolved_violations() throws Exception {
        // Arrange
        String name = "name".repeat(10);
        String comment = "// " + "a".repeat(100) + "\n";
        Path file = source("CustomerInformation", CUSTOMER.replace("id", name) + comment);
        Configuration config = config(RULES, "");
        // Act
        String preview = run(config, List.of(file), false);
        // Assert
        assertThat(preview).containsOnlyOnce("[LineLength]")
                .contains("CustomerInformation.java:5 [LineLength]", "(manual)")
                .contains("after formatting: line 9");
        assertThat(run(config, List.of(file), true)).startsWith(preview);
        assertThat(file).hasContent(EXPECTED.replace("id", name) + comment);
    }

    private static String suppress(String checks, int line) {
        return """
                <module name="SuppressionSingleFilter">
                    <property name="checks" value="%s"/>
                    <property name="lines" value="%d"/>
                </module>
                """.formatted(checks, line);
    }

    private Path source(String name, String contents) throws IOException {
        Path folder = Files.createDirectories(directory.resolve("sample"));
        return Files.writeString(folder.resolve(name + ".java"), contents);
    }

    private Configuration config(String checks, String filters) throws Exception {
        return config(checks, filters, "");
    }

    private Configuration config(String checks, String filters, String properties)
            throws Exception {
        Path xml = Files.writeString(directory.resolve("checkstyle.xml"), """
                <!DOCTYPE module PUBLIC "-//Checkstyle//DTD Checkstyle Configuration 1.3//EN"
                    "https://checkstyle.org/dtds/configuration_1_3.dtd">
                <module name="Checker">
                    %s
                    <module name="TreeWalker">
                        <module name="PackageDeclaration"/>
                        %s
                    </module>
                    <module name="LineLength"><property name="max" value="100"/></module>
                    %s
                </module>
                """.formatted(properties, checks, filters));
        return Audit.configuration(xml, new Properties());
    }

    private String run(Configuration config, List<Path> files, boolean apply, String... rules)
            throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var audit = new Audit(config); var out = new PrintStream(bytes, true, UTF_8)) {
            JavaFormatter.run(
                    directory,
                    audit,
                    files,
                    files.stream().map(Path::toString).toList(),
                    true,
                    List.of(rules),
                    apply,
                    out
            );
        }
        return bytes.toString(UTF_8);
    }
}
