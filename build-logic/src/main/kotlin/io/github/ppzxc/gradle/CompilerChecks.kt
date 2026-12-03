package io.github.ppzxc.gradle

import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone
import org.gradle.api.Project
import org.gradle.api.tasks.compile.JavaCompile

internal fun configureCompilerChecks(project: Project) {
    project.dependencies.add("errorprone", "com.google.errorprone:error_prone_core:${catalogVersion(project, "errorprone")}")
    project.dependencies.add("errorprone", "com.uber.nullaway:nullaway:${catalogVersion(project, "nullaway")}")

    fun compilerFlags(path: String) =
        project.providers.fileContents(project.layout.projectDirectory.file(path)).asText.map { contents ->
            contents.lineSequence().map { it.substringBefore('#').trim() }.filter { it.isNotEmpty() }.toList()
        }

    val errorProneFlags = compilerFlags("config/errorprone/checks.cfg")
    val nullAwayFlags = compilerFlags("config/nullaway/options.cfg")
    project.tasks.withType(JavaCompile::class.java).configureEach {
        val isMainCompilation = name == "compileJava"
        options.encoding = "UTF-8"
        options.release.set(25)
        options.compilerArgs.addAll(listOf("-Xlint:unchecked", "-Xlint:rawtypes"))
        options.compilerArgs.add("-Werror")

        options.errorprone {
            if (project.providers.gradleProperty("extendedErrorProne").isPresent) {
                allDisabledChecksAsWarnings.set(true)
                errorproneArgs.add("-XepAllSuggestionsAsWarnings")
            }
            errorproneArgs.addAll(errorProneFlags)
            errorproneArgs.addAll(nullAwayFlags)
            if (isMainCompilation) {
                check("RequireExplicitNullMarking", CheckSeverity.ERROR)
            } else {
                option("NullAway:HandleTestAssertionLibraries", true)
            }
            if (isMainCompilation || name == "compileBenchmarkJava") {
                check("InterruptedExceptionSwallowed", CheckSeverity.ERROR)
            }
            if (!isMainCompilation) warn("UnicodeInCode")
        }
    }
}
