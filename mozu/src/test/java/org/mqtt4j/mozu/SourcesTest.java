package org.mqtt4j.mozu;

import java.io.*;
import java.nio.file.*;
import java.nio.file.attribute.*;
import java.util.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.*;
import org.junit.jupiter.params.*;
import org.junit.jupiter.params.provider.*;

import org.mqtt4j.mozu.Sources.Snapshot;

import static org.assertj.core.api.Assertions.*;

class SourcesTest {

    Path root;
    Path first;
    Path second;
    List<Path> files;

    @BeforeEach
    void createSources(@TempDir Path directory) throws IOException {
        root = directory.toRealPath().resolve("project");
        Files.createDirectories(root.resolve("src/test"));
        first = Files.writeString(root.resolve("src/A.java"), "original");
        second = Files.createFile(root.resolve("src/test/B.java"));
        Files.createFile(root.resolve("src/Ignored.java"));
        Files.createDirectory(root.resolve("empty"));
        Files.createDirectories(root.resolve("module/build/generated"));
        Files.createFile(root.resolve("module/build/generated/C.java"));
        Path outside = Files.createFile(root.resolveSibling("Outside.java"));
        files = List.of(second, first, outside, second);
    }

    @Test
    void only_checked_sources_are_included_once_in_stable_order() throws Exception {
        assertThat(Sources.select(root, files, List.of(), true, false))
                .containsExactly(first, second);
        assertThat(Sources.select(root, files, List.of("."), true, true))
                .containsExactly(first, second);
        assertThat(Sources.select(root, files, List.of("src", "src/test/B.java"), true, true))
                .containsExactly(first, second);
        assertThat(Sources.select(root, files, List.of("src"), false, true)).containsExactly(first);
    }

    @Test
    void a_package_named_build_is_a_valid_source_directory() throws IOException {
        // Arrange
        Path folder = Files.createDirectories(root.resolve("src/main/java/sample/build"));
        Path tool = Files.createFile(folder.resolve("Tool.java"));
        // Act & Assert
        assertThat(Sources.select(root, List.of(tool), List.of("src"), true, true))
                .containsExactly(tool);
    }

    @Test
    void writing_requires_a_path_even_with_only_one_source() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Sources.select(root, List.of(first), List.of(), true, true))
                .withMessageContaining("--path");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "", " ", "missing", "src/Ignored.java", "empty", "../Outside.java",
            "src/../../Outside.java", "module/build/generated/C.java"
    })
    void a_bad_path_invalidates_the_entire_selection(String invalid) {
        List<String> paths = List.of("src", invalid);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Sources.select(root, files, paths, true, true));
    }

    @Test
    void symbolic_links_cannot_extend_the_selection() throws IOException {
        // Arrange
        Path outside = root.resolveSibling("Outside.java");
        Path link = Files.createSymbolicLink(root.resolve("src/Link.java"), outside);
        Path folder = Files.createSymbolicLink(root.resolve("alias"), root.resolve("src"));
        List<Path> candidates = List.of(first, link, folder.resolve("A.java"));
        // Act & Assert
        assertThat(Sources.select(root, candidates, List.of("."), true, true)).containsOnly(first);
        assertThatIllegalArgumentException().isThrownBy(() ->
                Sources.select(root, candidates, List.of("src/Link.java"), true, true));
        assertThatIllegalArgumentException().isThrownBy(() ->
                Sources.select(root, candidates, List.of("alias"), true, true));
    }

    @Test
    void a_detected_external_change_stops_replacement() throws IOException {
        // Arrange
        Snapshot original = Snapshot.read(first);
        Files.writeString(first, "changed elsewhere");
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Sources.replace(first, original, "new"));
        assertThat(first).hasContent("changed elsewhere");
        assertThat(root.resolve("src")).isDirectoryNotContaining("glob:**.tmp");
    }

    @Test
    void changed_content_with_the_same_size_and_timestamp_is_detected() throws IOException {
        // Arrange
        Snapshot original = Snapshot.read(first);
        Files.writeString(first, "modified");
        Files.setLastModifiedTime(first, original.stamp().modified());
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Sources.replace(first, original, "new"));
        assertThat(first).hasContent("modified");
        assertThat(root.resolve("src")).isDirectoryNotContaining("glob:**.tmp");
    }

    @Test
    void a_replacement_with_identical_content_and_timestamp_is_detected() throws IOException {
        // Arrange
        Snapshot original = Snapshot.read(first);
        Assumptions.assumeTrue(original.stamp().key() != null);
        Path other = Files.writeString(root.resolve("other"), original.text());
        Files.setLastModifiedTime(other, original.stamp().modified());
        Files.move(other, first, StandardCopyOption.REPLACE_EXISTING);
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Sources.replace(first, original, "new"));
        assertThat(first).hasContent("original");
    }

    @Test
    void a_touch_without_a_content_change_is_detected() throws IOException {
        // Arrange
        Snapshot original = Snapshot.read(first);
        Files.setLastModifiedTime(first, FileTime.fromMillis(1));
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Sources.replace(first, original, "new"));
        assertThat(first).hasContent("original");
    }

    @Test
    void a_link_substituted_for_a_source_is_rejected() throws IOException {
        // Arrange
        Snapshot original = Snapshot.read(first);
        Files.move(first, second, StandardCopyOption.REPLACE_EXISTING);
        Files.createSymbolicLink(first, second);
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Sources.replace(first, original, "new"));
        assertThat(first).isSymbolicLink();
        assertThat(second).hasContent("original");
    }

    @Test
    void a_source_must_be_a_regular_file() throws IOException {
        // Arrange
        Path folder = root.resolve("empty");
        // Act & Assert
        assertThatIOException().isThrownBy(() -> Snapshot.read(folder));
        assertThat(folder).isEmptyDirectory();
        assertThat(root).isDirectoryNotContaining("glob:**.tmp");
    }

    @Test
    void a_write_failure_distinguishes_completed_files_from_the_rest() throws IOException {
        // Arrange
        Path last = Files.writeString(root.resolve("src/Last.java"), "original");
        var changes = new LinkedHashMap<Path, String>();
        changes.put(first, "updated");
        changes.put(second, "updated");
        changes.put(last, "updated");
        var originals = new HashMap<Path, Snapshot>();
        for (Path file : changes.keySet()) {
            originals.put(file, Snapshot.read(file));
        }
        Files.writeString(second, "other edit");
        var output = new ByteArrayOutputStream();
        // Act
        try (var log = new PrintStream(output)) {
            assertThatIOException().isThrownBy(() ->
                    JavaFormatter.write(root, originals, changes, log));
        }
        // Assert
        assertThat(output.toString()).contains(
                "Updated src/A.java",
                "Not written src/test/B.java",
                "Not written src/Last.java"
        );
        assertThat(first).hasContent("updated");
        assertThat(second).hasContent("other edit");
        assertThat(last).hasContent("original");
    }

    @Test
    void replacement_preserves_posix_permissions() throws IOException {
        // Arrange
        Assumptions.assumeTrue(Files.getFileStore(first).supportsFileAttributeView("posix"));
        Set<PosixFilePermission> permissions = PosixFilePermissions.fromString("rwxr-----");
        Files.setPosixFilePermissions(first, permissions);
        // Act
        Sources.replace(first, Snapshot.read(first), "updated");
        // Assert
        assertThat(first).hasContent("updated");
        assertThat(Files.getPosixFilePermissions(first)).isEqualTo(permissions);
    }
}
