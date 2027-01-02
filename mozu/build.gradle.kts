plugins {
    id("hato.java-conventions")
}

description = "Mozu checks and formats Java declarations with Checkstyle. Not published."

val sourceDependencies = configurations.dependencyScope("sourceDependencies")
val javaSources = configurations.resolvable("javaSources") {
    extendsFrom(sourceDependencies.get())
}

dependencies {
    implementation(libs.checkstyle)
    for (module in rootProject.subprojects) {
        if (module.name != "site") {
            add(
                sourceDependencies.name,
                project(path = module.path, configuration = "checkstyleSources")
            )
        }
    }
}

for ((taskName, help) in mapOf(
    "formatJavaRules" to "Lists the enabled Java formatting rules.",
    "formatJavaPreview" to "Previews safe Java formatting changes.",
    "formatJava" to "Applies safe Java formatting changes. Requires --path.",
)) {
    tasks.register<FormatJava>(taskName) {
        group = "formatting"
        description = help
        classpath.from(sourceSets.main.map { it.runtimeClasspath })
        configuration.set(checkstyle.configFile)
        configProperties.putAll(checkstyle.configProperties.mapValues { it.value.toString() })
        configProperties.put("config_loc", checkstyle.configDirectory.get().asFile.absolutePath)
        if (taskName != "formatJavaRules") {
            sources.from(javaSources)
        }
        if (taskName == "formatJava") {
            // Mozu atomically replaces sources. Invalidate their snapshots even when
            // file watching is off, without making user files build outputs.
            dependsOn(classpath, sources)
            destroyables.register(sources)
        } else {
            inputs.files(classpath).withNormalizer(ClasspathNormalizer::class.java)
            inputs.file(configuration)
            inputs.files(sources)
        }
        recursive.convention(true)
    }
}
