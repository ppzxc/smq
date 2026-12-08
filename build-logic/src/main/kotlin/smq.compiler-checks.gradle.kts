import io.github.ppzxc.gradle.catalogLibrary
import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    id("net.ltgt.errorprone")
}

dependencies {
    errorprone(catalogLibrary("errorprone-core"))
    errorprone(catalogLibrary("nullaway"))
}

fun compilerFlags(path: String) =
    providers.fileContents(layout.projectDirectory.file(path)).asText.map { contents ->
        contents.lineSequence().map { it.substringBefore('#').trim() }.filter { it.isNotEmpty() }.toList()
    }

val errorProneFlags = compilerFlags("config/errorprone/checks.cfg")
val nullAwayFlags = compilerFlags("config/nullaway/options.cfg")

tasks.withType<JavaCompile>().configureEach {
    val isMainCompilation = name == "compileJava"
    options.encoding = "UTF-8"
    options.release = 25
    options.compilerArgs.addAll(listOf("-Xlint:unchecked", "-Xlint:rawtypes", "-Werror"))

    options.errorprone {
        if (providers.gradleProperty("extendedErrorProne").isPresent) {
            allDisabledChecksAsWarnings = true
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
