package org.mqtt4j.mozu;

import java.io.File;
import java.io.IOException;
import java.io.Serial;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

/// Checkstyle 14 reads FileText through toPath() on the absolute File, but uses the
/// file name and absolute path for package checks, TreeWalker and audit filters.
/// Redirect only the read. NewlineAtEndOfFile reads the original via RandomAccessFile,
/// which is safe because the edits never touch the final line ending.
final class PreviewFile extends File implements AutoCloseable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String directory;
    private final String copy;

    PreviewFile(Path original, Path relative) throws IOException {
        super(original.toString());
        if (relative.isAbsolute() || relative.normalize().startsWith("..")) {
            throw new IllegalArgumentException("Invalid relative path " + relative);
        }
        Path root = Files.createTempDirectory("checkstyle-");
        directory = root.toString();
        copy = root.resolve(relative).toString();
        Files.createDirectories(requireNonNull(toPath().getParent()));
    }

    @Override
    public File getAbsoluteFile() {
        return this;
    }

    @Override
    public Path toPath() {
        return Path.of(copy);
    }

    @Override
    public void close() throws IOException {
        Path path = toPath();
        while (!path.toString().equals(directory)) {
            Files.deleteIfExists(path);
            path = requireNonNull(path.getParent());
        }
        Files.delete(path);
    }
}
