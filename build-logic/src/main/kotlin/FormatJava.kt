import org.gradle.api.DefaultTask
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.file.ProjectLayout
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.ListProperty
import org.gradle.api.provider.MapProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.Internal
import org.gradle.api.tasks.TaskAction
import org.gradle.api.tasks.options.Option
import org.gradle.process.ExecOperations
import org.gradle.work.DisableCachingByDefault
import java.util.Properties
import javax.inject.Inject

@DisableCachingByDefault(because = "Lists rules, previews changes or edits selected sources in place")
abstract class FormatJava @Inject constructor(
    private val execution: ExecOperations,
    private val layout: ProjectLayout,
) : DefaultTask() {
    // File inputs and in-place replacements are mutually exclusive in Gradle.
    // Register them per task in mozu/build.gradle.kts.
    @get:Internal
    abstract val classpath: ConfigurableFileCollection

    @get:Internal
    abstract val configuration: RegularFileProperty

    @get:Input
    abstract val configProperties: MapProperty<String, String>

    @get:Internal
    abstract val sources: ConfigurableFileCollection

    @get:Input
    @get:Option(option = "path", description = "File or directory relative to the root (repeatable)")
    abstract val paths: ListProperty<String>

    @get:Input
    @get:Option(option = "rule", description = "Name from formatJavaRules (repeatable)")
    abstract val rules: ListProperty<String>

    @get:Input
    @get:Option(option = "recursive", description = "Include subdirectories (default)")
    abstract val recursive: Property<Boolean>

    @TaskAction
    fun runFormatter() {
        val properties = temporaryDir.resolve("config.properties")
        val values = Properties().apply { putAll(configProperties.get()) }
        properties.outputStream().use { values.store(it, null) }
        // Keep the command line short even on Windows. NUL cannot appear in a path.
        val manifest = temporaryDir.resolve("sources")
        manifest.writeText(sources.joinToString("\u0000") { it.absolutePath })
        execution.javaexec {
            workingDir = layout.settingsDirectory.asFile
            classpath = this@FormatJava.classpath
            mainClass.set("org.mqtt4j.mozu.JavaFormatter")
            args(name, configuration.get().asFile, properties, manifest, recursive.get())
            args(paths.get().map { "--path=$it" })
            args(rules.get().map { "--rule=$it" })
        }
    }
}
