package org.mqtt4j.mozu;

import java.io.PrintStream;
import java.nio.file.Path;
import java.util.List;

final class Diff {

    private Diff() {}

    // Whitespace edits preserve all non-whitespace characters in order. Count those
    // characters to align the next unchanged line without a general diff algorithm.
    static void print(PrintStream out, Path path, String before, String after) {
        out.println("--- a/" + path);
        out.println("+++ b/" + path);
        List<String> left = before.lines().toList();
        List<String> right = after.lines().toList();
        int i = 0;
        int j = 0;
        while (i < left.size() || j < right.size()) {
            if (i < left.size() && j < right.size() && left.get(i).equals(right.get(j))) {
                i++;
                j++;
                continue;
            }

            int old = i;
            int updated = j;
            int balance = 0;
            do {
                if (i < left.size() && balance <= 0) {
                    balance += width(left.get(i++));
                }
                if (j < right.size() && balance >= 0) {
                    balance -= width(right.get(j++));
                }
            } while (balance != 0);
            out.printf("@@ -%d,%d +%d,%d @@%n", old + 1, i - old, updated + 1, j - updated);
            left.subList(old, i).forEach(line -> out.println("-" + line));
            right.subList(updated, j).forEach(line -> out.println("+" + line));
        }
    }

    private static int width(String line) {
        return (int) line.chars().filter(c -> !Character.isWhitespace(c)).count();
    }
}
