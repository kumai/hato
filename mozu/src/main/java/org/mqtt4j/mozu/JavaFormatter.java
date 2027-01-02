package org.mqtt4j.mozu;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import com.puppycrawl.tools.checkstyle.api.CheckstyleException;
import com.puppycrawl.tools.checkstyle.api.Configuration;

import org.mqtt4j.mozu.Sources.Snapshot;

import static java.util.Objects.requireNonNull;

public final class JavaFormatter {

    private JavaFormatter() {}

    public static void main(String[] args) throws IOException, CheckstyleException {
        var properties = new Properties();
        try (InputStream input = Files.newInputStream(Path.of(args[2]))) {
            properties.load(input);
        }
        Configuration configuration = Audit.configuration(Path.of(args[1]), properties);
        try (var audit = new Audit(configuration)) {
            if (args[0].equals("formatJavaRules")) {
                audit.rules(List.of()).forEach((name, description) ->
                        System.out.println(name + "  " + description));
                return;
            }

            var paths = new ArrayList<String>();
            var rules = new ArrayList<String>();
            for (int i = 5; i < args.length; i++) {
                if (args[i].startsWith("--path=")) {
                    paths.add(args[i].substring("--path=".length()));
                } else if (args[i].startsWith("--rule=")) {
                    rules.add(args[i].substring("--rule=".length()));
                } else {
                    throw new IllegalArgumentException(args[i]);
                }
            }

            List<Path> sources = List.of(Files.readString(Path.of(args[3])).split("\0")).stream()
                    .map(Path::of)
                    .toList();
            run(
                    Path.of("").toRealPath(),
                    audit,
                    sources,
                    paths,
                    Boolean.parseBoolean(args[4]),
                    rules,
                    args[0].equals("formatJava"),
                    System.out
            );
        }
    }

    static void run(
            Path root,
            Audit audit,
            List<Path> sources,
            List<String> paths,
            boolean recursive,
            Collection<String> requested,
            boolean apply,
            PrintStream out
    ) throws IOException, CheckstyleException {
        Map<String, String> rules = audit.rules(requested);
        List<Path> files = Sources.select(root, sources, paths, recursive, apply);
        var originals = new LinkedHashMap<Path, Snapshot>();
        for (Path file : files) {
            originals.put(file, Snapshot.read(file));
        }
        audit.process(files.stream().map(Path::toFile).toList());
        List<Path> checked = Sources.matching(
                root,
                files.stream().filter(audit::checked).toList(),
                paths,
                recursive
        );
        var changes = new LinkedHashMap<Path, String>();
        for (Path file : checked) {
            Path relative = root.relativize(file);
            Snapshot snapshot = requireNonNull(originals.get(file));
            snapshot.stamp().verify(file);
            String original = snapshot.text();
            var revision = new Revision(
                    original,
                    audit.reports(file),
                    audit.selected(file, rules.keySet())
            );
            String updated = revision.format(
                    file,
                    relative,
                    audit.configuration,
                    rules.keySet(),
                    requested.isEmpty(),
                    out
            );
            if (!original.equals(updated)) {
                changes.put(file, updated);
                Diff.print(out, relative, original, updated);
            }
        }
        out.println("Checked " + checked.size() + " Java files. Changes in "
                + changes.size() + ".");
        if (apply) {
            write(root, originals, changes, out);
        }
    }

    static void write(
            Path root,
            Map<Path, Snapshot> originals,
            Map<Path, String> changes,
            PrintStream out
    ) throws IOException {
        var pending = new ArrayDeque<>(changes.keySet());
        try {
            for (var entry : changes.entrySet()) {
                Path file = entry.getKey();
                Sources.replace(file, requireNonNull(originals.get(file)), entry.getValue());
                pending.removeFirst();
                out.println("Updated " + root.relativize(file));
            }
        } catch (IOException failure) {
            pending.forEach(file -> out.println("Not written " + root.relativize(file)));
            throw failure;
        }
    }
}
