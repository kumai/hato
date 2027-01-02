package org.mqtt4j.mozu;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFileAttributeView;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;

import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

final class Sources {

    private Sources() {}

    static List<Path> select(
            Path root,
            Collection<Path> sources,
            List<String> paths,
            boolean recursive,
            boolean apply
    ) throws IOException {
        if (apply && paths.isEmpty()) {
            throw new IllegalArgumentException("formatJava requires --path. Use --path=. for all.");
        }

        var candidates = new TreeSet<Path>();
        for (Path file : sources) {
            Path path = root.resolve(file).normalize();
            if (path.startsWith(root) && path.toString().endsWith(".java")
                    && Files.isRegularFile(path) && path.toRealPath().equals(path)) {
                candidates.add(path);
            }
        }

        return matching(root, candidates, paths, recursive);
    }

    // Apply the same per-path test again after Checkstyle's file exclusions.
    static List<Path> matching(
            Path root,
            Collection<Path> candidates,
            List<String> paths,
            boolean recursive
    ) throws IOException {
        if (paths.isEmpty()) {
            return List.copyOf(candidates);
        }

        var selected = new TreeSet<Path>();
        for (String name : paths) {
            Path path = root.resolve(name).normalize();
            if (name.isBlank() || !path.startsWith(root) || !Files.exists(path)
                    || !path.equals(root.resolve(name).toRealPath())) {
                throw new IllegalArgumentException("Invalid --path=" + name);
            }

            boolean found = false;
            for (Path candidate : candidates) {
                if (candidate.equals(path) || path.equals(candidate.getParent())
                        || recursive && candidate.startsWith(path)) {
                    found = true;
                    selected.add(candidate);
                }
            }
            if (!found) {
                throw new IllegalArgumentException("No checked Java sources under --path=" + name);
            }
        }
        return List.copyOf(selected);
    }

    record Stamp(@Nullable Object key, FileTime modified, long size) {
        static Stamp read(Path file) throws IOException {
            // Resolve the path first so the attribute read is the last I/O before a move.
            if (!file.toRealPath().equals(file)) {
                throw new IOException("Source path changed while formatting " + file);
            }
            BasicFileAttributes attributes = Files.readAttributes(
                    file,
                    BasicFileAttributes.class,
                    LinkOption.NOFOLLOW_LINKS
            );
            if (!attributes.isRegularFile()) {
                throw new IOException("Source is no longer a regular file at " + file);
            }
            return new Stamp(
                    attributes.fileKey(),
                    attributes.lastModifiedTime(),
                    attributes.size()
            );
        }

        void verify(Path file) throws IOException {
            if (!equals(read(file))) {
                throw new IOException("Source changed while formatting " + file);
            }
        }
    }

    record Snapshot(String text, Stamp stamp) {
        static Snapshot read(Path file) throws IOException {
            Stamp before = Stamp.read(file);
            String text = Files.readString(file);
            before.verify(file);
            return new Snapshot(text, before);
        }

        void verify(Path file) throws IOException {
            stamp.verify(file);
            if (!text.equals(Files.readString(file))) {
                throw new IOException("Source changed while formatting " + file);
            }
            // A rename during the read can leave the open descriptor pointing at the old file.
            stamp.verify(file);
        }
    }

    static void replace(Path file, Snapshot original, String updated) throws IOException {
        original.stamp().verify(file);
        Path temporary = Files.createTempFile(requireNonNull(file.getParent()), ".format-", ".tmp");
        try {
            Files.writeString(temporary, updated);
            if (Files.getFileAttributeView(file, PosixFileAttributeView.class) != null) {
                Files.setPosixFilePermissions(temporary, Files.getPosixFilePermissions(file));
            }
            // Atomic replacement still leaves a race with saves after the last check.
            original.verify(file);
            Files.move(
                    temporary,
                    file,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING
            );
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
