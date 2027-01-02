// Conventions shared by every Java project in the build: toolchain, compiler settings, and tests.
// Projects that are not published (examples, native-smoke) apply this directly; the published
// modules get it through hato.java-library.

import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.quality.Checkstyle
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    java
    checkstyle
    id("net.ltgt.errorprone")
}

val libs = the<VersionCatalogsExtension>().named("libs")

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

dependencies {
    // JSpecify documents nullness for readers and static analysis. It is compile-time only: the
    // published jars declare no dependency on it, and consumers compile without it (CONTRIBUTING.md).
    compileOnly(libs.findLibrary("jspecify").get())
    // NullAway checks the nullness contract of every @NullMarked package inside javac.
    add("errorprone", libs.findLibrary("errorprone-core").get())
    add("errorprone", libs.findLibrary("nullaway").get())
    // Checkstyle enforces the layout and import rules of docs/conventions/java.md.
    add("checkstyle", libs.findLibrary("checkstyle").get())
    add("checkstyle", project(":mozu")) { isTransitive = false }
}

// Share the live source trees, including suites added later, without compiling the projects.
val checkedJava = files()
sourceSets.all {
    val outputDirectory = layout.buildDirectory
    checkedJava.from(allJava.filter { !it.toPath().startsWith(outputDirectory.get().asFile.toPath()) })
}
val sourceFiles = configurations.dependencyScope("checkstyleSourceFiles")
dependencies.add(sourceFiles.name, checkedJava)
configurations.consumable("checkstyleSources") {
    extendsFrom(sourceFiles.get())
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release = 25
    // Every lint category is on and warnings fail the build. Turn a category off here only with a reason.
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror", "-Xdoclint:all,-missing"))
    options.errorprone {
        // Error Prone is the vehicle for NullAway only; its own bug patterns are not enabled.
        disableAllChecks = true
        check("NullAway", CheckSeverity.ERROR)
        // Only @NullMarked code is checked, with JSpecify semantics including generics.
        option("NullAway:OnlyNullMarked", "true")
        option("NullAway:JSpecifyMode", "true")
        option("NullAway:CheckOptionalEmptiness", "true")
        option("NullAway:HandleTestAssertionLibraries", "true")
    }
}

checkstyle {
    // Rules: config/checkstyle/checkstyle.xml. A finding fails the build, as a javac warning does.
    maxWarnings = 0
}

// Let Checkstyle snapshot the same sources it will read, even with parallel projects.
// Running a check by itself must never schedule a source rewrite.
tasks.withType<Checkstyle>().configureEach {
    mustRunAfter(":mozu:formatJava")
}

tasks.withType<Javadoc>().configureEach {
    options.encoding = "UTF-8"
    options.locale = "en"
    // Javadoc is written in Markdown (JEP 467). Missing comments are not an error; wrong ones are.
    (options as StandardJavadocDocletOptions).addBooleanOption("Xdoclint:all,-missing", true)
}

// The integration tests against EMQX, HiveMQ CE, NanoMQ, and RabbitMQ are the classes named after
// them. CI runs them in a job of their own, one broker at a time, so that the main job stays
// within its time budget: -Phato.interop=none leaves them all out, and -Phato.interop=emqx
// (hivemq, nanomq, rabbitmq) runs only the classes of that broker. Without the property, every
// integration test runs.
val interopBrokers = mapOf(
    "emqx" to "Emqx",
    "hivemq" to "HiveMq",
    "nanomq" to "NanoMq",
    "rabbitmq" to "RabbitMq",
)
val interop = providers.gradleProperty("hato.interop").orNull
require(interop == null || interop == "none" || interop in interopBrokers) {
    "hato.interop must be none or one of ${interopBrokers.keys}, not $interop"
}

testing {
    suites {
        withType<JvmTestSuite>().configureEach {
            useJUnitJupiter(libs.findVersion("junit").get().requiredVersion)
            dependencies {
                implementation(libs.findLibrary("assertj-core").get())
                compileOnly(libs.findLibrary("jspecify").get())
            }
            targets.configureEach {
                testTask.configure {
                    testLogging {
                        // Skipped tests are listed as well: a test that did not run must not
                        // look like one that passed.
                        events("failed", "skipped")
                        exceptionFormat = TestExceptionFormat.FULL
                    }
                }
            }
        }

        // Tests that need a real broker, Docker, or the network. Everything else is a unit test.
        register<JvmTestSuite>("integrationTest") {
            dependencies {
                implementation(project())
            }
        }

        // Every suite but the unit tests is of that kind: integrationTest, and the suites that a
        // project adds for such tests that need settings of their own.
        matching { it.name != "test" }.withType<JvmTestSuite>().configureEach {
            targets.configureEach {
                testTask.configure {
                    shouldRunAfter(tasks.named("test"))
                    // Tests that need Docker fail without it, so no build passes without them
                    // (design doc chapter 13). Without Docker, skip them with
                    // -Phato.docker.required=false, or put hato.docker.required=false in
                    // ~/.gradle/gradle.properties. The value is a test input, so results of runs
                    // that skipped them are never reused for runs that require Docker.
                    systemProperty(
                        "hato.docker.required",
                        providers.gradleProperty("hato.docker.required").orElse("true").get()
                    )
                }
            }
        }

        named<JvmTestSuite>("integrationTest") {
            targets.configureEach {
                testTask.configure {
                    filter {
                        when (interop) {
                            null -> {}
                            "none" -> interopBrokers.values.forEach {
                                excludeTestsMatching("*.$it*")
                            }
                            else -> {
                                includeTestsMatching("*.${interopBrokers.getValue(interop)}*")
                                // Projects without tests against that broker run none.
                                isFailOnNoMatchingTests = false
                            }
                        }
                    }
                }
            }
        }
    }
}

tasks.named("check") {
    dependsOn(testing.suites.matching { it.name != "test" })
}

// Tests run on the toolchain's JDK unless -Phato.testJava=<release> names another one. CI uses it
// to run the tests on the newest JDK release while the classes still target Java 25.
val testJava = providers.gradleProperty("hato.testJava").orNull
if (testJava != null) {
    tasks.withType<Test>().configureEach {
        javaLauncher = javaToolchains.launcherFor {
            languageVersion = JavaLanguageVersion.of(testJava)
        }
    }
}

// Byte-for-byte reproducible jars.
tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}
