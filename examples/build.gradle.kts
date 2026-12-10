import java.time.Duration

plugins {
    id("hato.java-conventions")
    application
}

description = "Usage examples. Not published."

dependencies {
    implementation(project(":hato"))
    implementation(libs.micrometer.core)
}

application {
    mainClass = "org.mqtt4j.hato.examples.Hello"
}

// The examples that start their own broker run in the build, so that one that stops working, or
// whose shutdown never ends, fails it.
val runExamples = listOf(
    "Hello",
    "HandOffToMailbox",
    "MailboxLanes",
    "MicrometerMonitoring",
    "RenewBrokerCertificate",
    "AuthenticateWithSasl"
).map { example ->
    tasks.register<JavaExec>("run$example") {
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        description = "Runs the $example example against its own embedded broker."
        classpath = sourceSets.main.get().runtimeClasspath
        mainClass = "org.mqtt4j.hato.examples.$example"
        timeout = Duration.ofMinutes(1)
    }
}

// The mechanism is the application's choice, and the example takes it as its argument. The build
// gives it DIGEST-MD5 because the JDK has both ends of that one, and its exchange has every
// step: the broker challenges the client, and sends its last data as it accepts. It is an
// obsolete mechanism (RFC 6331), and the build's choice recommends it to nobody.
tasks.named<JavaExec>("runAuthenticateWithSasl") {
    args("DIGEST-MD5")
}

tasks.named("check") {
    dependsOn(runExamples)
}
