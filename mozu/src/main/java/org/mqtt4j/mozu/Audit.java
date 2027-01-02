package org.mqtt4j.mozu;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

import com.puppycrawl.tools.checkstyle.Checker;
import com.puppycrawl.tools.checkstyle.ConfigurationLoader;
import com.puppycrawl.tools.checkstyle.PackageNamesLoader;
import com.puppycrawl.tools.checkstyle.PackageObjectFactory;
import com.puppycrawl.tools.checkstyle.PropertiesExpander;
import com.puppycrawl.tools.checkstyle.TreeWalkerFilter;
import com.puppycrawl.tools.checkstyle.api.AbstractViolationReporter;
import com.puppycrawl.tools.checkstyle.api.AuditEvent;
import com.puppycrawl.tools.checkstyle.api.AuditListener;
import com.puppycrawl.tools.checkstyle.api.CheckstyleException;
import com.puppycrawl.tools.checkstyle.api.Configuration;
import com.puppycrawl.tools.checkstyle.api.Filter;
import com.puppycrawl.tools.checkstyle.api.SeverityLevel;

import org.mqtt4j.mozu.Layout.Fix;

import static com.puppycrawl.tools.checkstyle.ConfigurationLoader.IgnoredModulesOptions.OMIT;
import static java.util.Objects.requireNonNull;

/// Only the normal Checkstyle listener decides which findings are eligible for formatting.
final class Audit implements AuditListener, AutoCloseable {

    enum Suppression { NONE, DIAGNOSTIC, EDIT }

    record Diagnostic(int column, String message, Suppression suppression) {
        Diagnostic(int column, String message) {
            this(column, message, Suppression.NONE);
        }

        Diagnostic suppress(Suppression kind) {
            return new Diagnostic(column, message, kind);
        }

        boolean visible() {
            return suppression != Suppression.DIAGNOSTIC;
        }
    }

    private enum Mode { NORMAL, UNFILTERED, PROBE }

    final Configuration configuration;
    private final Path base;
    private final Checker checker = new Checker();
    private final List<AbstractViolationReporter> modules = new ArrayList<>();
    private final Map<String, List<Fix>> candidates = new HashMap<>();
    private final Map<Location, Set<Location>> probes = new HashMap<>();
    private final Map<String, Map<Location, Diagnostic>> reports = new HashMap<>();
    private boolean filtered;

    static Configuration configuration(Path xml, Properties properties)
            throws CheckstyleException {
        return ConfigurationLoader.loadConfiguration(
                xml.toString(),
                new PropertiesExpander(properties),
                OMIT
        );
    }

    Audit(Configuration configuration) throws CheckstyleException {
        this(configuration, Mode.NORMAL);
    }

    private Audit(Configuration configuration, Mode mode) throws CheckstyleException {
        this.configuration = configuration;
        boolean relativePaths = List.of(configuration.getPropertyNames()).contains("basedir");
        base = Path.of(relativePaths ? configuration.getProperty("basedir") : "").toAbsolutePath();
        ClassLoader loader = Audit.class.getClassLoader();
        var factory = new PackageObjectFactory(PackageNamesLoader.getPackageNames(loader), loader);
        checker.setModuleClassLoader(loader);
        checker.setModuleFactory(name -> {
            Object module = factory.createModule(name);
            if (module instanceof AbstractViolationReporter reporter) {
                modules.add(reporter);
            }
            if (module instanceof DeclarationCheck check) {
                if (mode == Mode.NORMAL) {
                    check.collectWith(fix -> candidates
                            .computeIfAbsent(check.getFilePath(), _ -> new ArrayList<>())
                            .add(fix));
                } else if (mode == Mode.PROBE) {
                    check.probeWith((location, probe) ->
                            probes.computeIfAbsent(location, _ -> new HashSet<>()).add(probe));
                }
            }
            // Keep file exclusions in every pass. Only bypass violation filters.
            if (module instanceof Filter || module instanceof TreeWalkerFilter) {
                filtered = true;
                if (mode == Mode.UNFILTERED) {
                    if (module instanceof Filter) {
                        return (Filter) _ -> true;
                    }
                    return (TreeWalkerFilter) _ -> true;
                }
            }
            return module;
        });
        checker.addListener(this);
        try {
            checker.configure(configuration);
        } catch (CheckstyleException | RuntimeException e) {
            checker.destroy();
            throw e;
        }
    }

    Map<String, String> rules(Collection<String> requested) {
        var enabled = new TreeMap<String, String>();
        var names = new HashSet<String>();
        var ambiguous = new HashSet<String>();
        for (AbstractViolationReporter module : modules) {
            if (module.getSeverityLevel() == SeverityLevel.IGNORE) {
                continue;
            }
            String name = Location.name(module.getClass().getName(), module.getId());
            if (!names.add(name)) {
                ambiguous.add(name);
            }
            if (module instanceof DeclarationCheck check) {
                enabled.put(name, check.description);
            }
        }

        for (String name : requested) {
            if (ambiguous.contains(name)) {
                throw new IllegalArgumentException("Ambiguous rule " + name + ". Set unique ids.");
            }
            if (name.isBlank() || !enabled.containsKey(name)) {
                throw new IllegalArgumentException("Unknown, disabled or unsupported rule " + name);
            }
        }
        if (!requested.isEmpty()) {
            enabled.keySet().retainAll(requested);
        }
        return enabled;
    }

    void process(List<File> files) throws CheckstyleException {
        checker.process(files);
        if (!filtered) {
            return;
        }

        includeSuppressed(files);
        if (!candidates.isEmpty()) {
            List<File> affected = files.stream()
                    .filter(file -> candidates.containsKey(file.getAbsolutePath()))
                    .toList();
            checkEditRanges(affected);
        }
    }

    // Include hidden diagnostics from *all* rules when checking for suppression drift.
    private void includeSuppressed(List<File> files) throws CheckstyleException {
        try (var raw = new Audit(configuration, Mode.UNFILTERED)) {
            raw.checker.process(files);
            if (!raw.reports.keySet().equals(reports.keySet())) {
                throw new IllegalArgumentException("Inconsistent Checkstyle file selection.");
            }
            reports.forEach((file, visible) -> {
                Map<Location, Diagnostic> all = raw.reports.getOrDefault(file, Map.of());
                if (!all.entrySet().containsAll(visible.entrySet())) {
                    throw new IllegalArgumentException("Inconsistent reports for " + file);
                }
                all.forEach((location, diagnostic) -> visible.putIfAbsent(
                        location,
                        diagnostic.suppress(Suppression.DIAGNOSTIC)
                ));
            });
        }
    }

    // A line shift can also change which whitespace a later pass is allowed to edit.
    private void checkEditRanges(List<File> files) throws CheckstyleException {
        try (var probe = new Audit(configuration, Mode.PROBE)) {
            probe.checker.process(files);
            for (File file : files) {
                String name = file.getAbsolutePath();
                Set<Location> accepted = probe.reports.getOrDefault(name, Map.of()).keySet();
                requireNonNull(reports.get(name)).replaceAll((location, diagnostic) -> {
                    Set<Location> required = probe.probes.get(location);
                    if (diagnostic.visible() && required != null
                            && !accepted.containsAll(required)) {
                        return diagnostic.suppress(Suppression.EDIT);
                    }
                    return diagnostic;
                });
            }
        }
    }

    Map<Location, Diagnostic> reports(Path file) {
        return reports.getOrDefault(file.toString(), Map.of());
    }

    List<Fix> selected(Path file, Set<String> rules) {
        var selected = new ArrayList<Fix>();
        var seen = new HashSet<Location>();
        Map<Location, Diagnostic> diagnostics = reports(file);
        for (Fix fix : candidates.getOrDefault(file.toString(), List.of())) {
            if (!rules.contains(fix.locations().getFirst().rule())) {
                continue;
            }
            var visible = new ArrayList<Location>();
            boolean suppressed = false;
            for (Location location : fix.locations()) {
                Diagnostic diagnostic = diagnostics.get(location);
                if (diagnostic == null || !diagnostic.visible()) {
                    suppressed = true;
                    continue;
                }
                suppressed |= diagnostic.suppression() == Suppression.EDIT;
                if (!seen.add(location)) {
                    throw new IllegalArgumentException("Ambiguous finding. Set unique ids at "
                            + location.file() + ":" + location.line());
                }
                visible.add(location);
            }
            if (!visible.isEmpty()) {
                if (suppressed) {
                    selected.add(new Fix(visible, List.of(), "Partially suppressed declaration."));
                } else {
                    selected.add(fix);
                }
            }
        }
        return selected;
    }

    private String fileName(AuditEvent event) {
        return base.resolve(event.getFileName()).normalize().toString();
    }

    @Override
    public void addError(AuditEvent event) {
        if (event.getSourceName().equals(Checker.class.getName())) {
            throw new IllegalStateException(event.getMessage());
        }
        String file = fileName(event);
        var diagnostic = new Diagnostic(event.getColumn(), event.getMessage());
        Location location = Location.of(file, event);
        Diagnostic previous = reports.computeIfAbsent(file, _ -> new LinkedHashMap<>())
                .put(location, diagnostic);
        if (previous != null && !previous.equals(diagnostic)) {
            throw new IllegalArgumentException("Ambiguous diagnostic at " + file + ":"
                    + location.line());
        }
    }

    @Override
    public void addException(AuditEvent event, Throwable cause) {
        throw new IllegalStateException(event.getFileName(), cause);
    }

    @Override
    public void auditStarted(AuditEvent event) {}

    @Override
    public void auditFinished(AuditEvent event) {}

    @Override
    public void fileStarted(AuditEvent event) {
        reports.put(fileName(event), new LinkedHashMap<>());
    }

    boolean checked(Path file) {
        return reports.containsKey(file.toString());
    }

    @Override
    public void fileFinished(AuditEvent event) {}

    @Override
    public void close() {
        checker.destroy();
    }
}
