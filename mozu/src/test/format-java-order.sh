#!/bin/sh
# Run from the repository root. Exercise the real task graph without editing the checkout.
set -eu
mkdir -p build/tmp
work=$(mktemp -d "$PWD/build/tmp/format-java-order.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
git ls-files -z > "$work/files"
tar -cf "$work/project.tar" --null -T "$work/files"
cd "$work"
tar -xf project.tar
# Never read or publish a result for these synthetic sources in the shared build cache.
echo 'buildCache { local { directory = file("test-cache") } }' >> settings.gradle.kts

suites="main test integrationTest brokerIntegrationTest"
write_sources() {
    for suite in $suites; do
        file="hato/src/$suite/java/org/mqtt4j/hato/OrderProbe$suite.java"
        mkdir -p "$(dirname "$file")"
        cat > "$file" <<JAVA
package org.mqtt4j.hato;

class OrderProbe$suite {
    void example(
            int a, int b
    ) {}
}
JAVA
    done
}

run_checks() {
    ./gradlew --parallel --configuration-cache --build-cache --continue "$@" \
        :hato:checkstyleMain :hato:checkstyleTest \
        :hato:checkstyleIntegrationTest :hato:checkstyleBrokerIntegrationTest
}

# Reuse both caches. Restoring the invalid inputs must never reuse a passing result.
for attempt in 1 2; do
    write_sources
    run_checks "$@" formatJava --path=hato
    for suite in $suites; do
        file="hato/src/$suite/java/org/mqtt4j/hato/OrderProbe$suite.java"
        grep -q '^            int a,$' "$file"
    done
    write_sources
    if run_checks "$@" > checks.log 2>&1; then
        cat checks.log >&2
        echo "Checkstyle accepted the restored violations" >&2
        exit 1
    fi
    for suite in $suites; do
        file="hato/src/$suite/java/org/mqtt4j/hato/OrderProbe$suite.java"
        grep -q 'int a, int b' "$file"
        grep -q "OrderProbe$suite.java:5:20: .*\[MethodParameters\]" checks.log || {
            cat checks.log >&2
            exit 1
        }
    done
    echo "Pass $attempt: all four checks rejected the restored sources without rewriting them."
done
