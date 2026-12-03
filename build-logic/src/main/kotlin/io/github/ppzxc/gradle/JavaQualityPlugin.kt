package io.github.ppzxc.gradle

import io.github.ppzxc.gradle.policy.SPOTBUGS_FILTER
import io.github.ppzxc.gradle.policy.SPOTBUGS_TEST_FILTER
import com.diffplug.gradle.spotless.SpotlessExtension
import com.github.spotbugs.snom.Confidence
import com.github.spotbugs.snom.Effort
import com.github.spotbugs.snom.SpotBugsExtension
import com.github.spotbugs.snom.SpotBugsTask
import net.ltgt.gradle.errorprone.CheckSeverity
import net.ltgt.gradle.errorprone.errorprone
import net.ltgt.gradle.nullaway.nullaway
import org.gradle.api.GradleException
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.quality.Pmd
import org.gradle.api.plugins.quality.PmdExtension
import org.gradle.api.tasks.SourceSetContainer
import org.gradle.api.tasks.compile.JavaCompile
import io.github.ppzxc.gradle.policy.GeneratePolicyRuleSets
import io.github.ppzxc.gradle.policy.VerifyPolicyExceptions
import javax.xml.transform.TransformerFactory
import javax.xml.transform.stream.StreamResult
import javax.xml.transform.stream.StreamSource

// Gradle instantiates this class from the generated plugin descriptor.
@Suppress("unused")
class JavaQualityPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        project.pluginManager.apply("net.ltgt.errorprone")
        project.pluginManager.apply("net.ltgt.nullaway")
        project.pluginManager.apply("com.diffplug.spotless")
        project.pluginManager.apply("pmd")

        project.tasks.withType(Pmd::class.java).configureEach {
            if (!name.endsWith("Comments")) exclude("**/module-info.java")
            if (name in setOf("pmdMain", "pmdTest")) {
                incrementalAnalysis.set(false)
            }
        }

        configurePolicyExceptions(project)
        configurePmd(project)
        configureSpotBugs(project)

        project.dependencies.add("errorprone", "com.google.errorprone:error_prone_core:${catalogVersion(project, "errorprone")}")
        project.dependencies.add("errorprone", "com.uber.nullaway:nullaway:${catalogVersion(project, "nullaway")}")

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
                nullaway {
                    onlyNullMarked.set(true)
                    error()
                    if (isMainCompilation) {
                        requireExplicitNullMarking { error() }
                    } else {
                        option("HandleTestAssertionLibraries", true)
                    }
                }
                MUST_ERROR_PRONE_CHECKS.forEach { check(it, CheckSeverity.ERROR) }
                if (isMainCompilation || name == "compileBenchmarkJava") {
                    check("InterruptedExceptionSwallowed", CheckSeverity.ERROR)
                }
                if (!isMainCompilation) warn("UnicodeInCode")
            }
        }

        project.extensions.configure(SpotlessExtension::class.java) {
            java {
                target("src/*/java/**/*.java")
                palantirJavaFormat(catalogVersion(project, "palantir"))
            }
        }
    }

    private fun configurePolicyExceptions(project: Project) {
        check(project == project.rootProject) {
            "smq.java-quality supports the root project only: policy-exceptions.xml paths are root-relative and not filtered per project"
        }
        val registry = project.rootProject.layout.projectDirectory.file("config/policy/policy-exceptions.xml")
        val sourceSets = project.extensions.getByType(SourceSetContainer::class.java)

        val generate = project.tasks.register("generatePolicyRuleSets", GeneratePolicyRuleSets::class.java) {
            group = "verification"
            description = "Generates per-source-set PMD rulesets from the scoped policy exceptions."
            this.registry.set(registry)
            must.set(project.rootProject.layout.projectDirectory.file("config/pmd/must.xml"))
            should.set(project.rootProject.layout.projectDirectory.file("config/pmd/should.xml"))
            all.set(project.rootProject.layout.projectDirectory.file("config/pmd/all.xml"))
            this.sourceSets.set(project.provider { sourceSets.names.toList() })
            outputDir.set(project.layout.buildDirectory.dir("policy-exceptions/pmd"))
        }

        project.afterEvaluate {
            for (sourceSet in sourceSets.names) {
                for (kind in listOf("Should", "All", "")) {
                    val task = project.tasks.withType(Pmd::class.java)
                        .matching { it.name == "pmd${sourceSet.replaceFirstChar(Char::uppercase)}$kind" }
                    val generated = generate.flatMap { it.outputDir.file("$sourceSet-${kind.ifEmpty { "Must" }.lowercase()}.xml") }
                    task.configureEach { ruleSetFiles = project.files(generated) }
                }
            }
        }

        val verify = project.tasks.register("verifyPolicyExceptions", VerifyPolicyExceptions::class.java) {
            group = "verification"
            description = "Checks that every @SuppressWarnings matches an approved, unexpired policy exception."
            this.registry.set(registry)
            rootDir.set(project.rootProject.layout.projectDirectory)
            spotbugsFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER))
            spotbugsTestFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER))
            sources.from(project.provider { sourceSets.map { it.allJava } })
            sourceSetNames.set(project.provider { sourceSets.names.toList() })
            sourceSetOfFile.set(project.provider {
                val root = project.rootProject.projectDir.toPath()
                sourceSets.flatMap { set ->
                    set.allJava.files.map { root.relativize(it.toPath().toAbsolutePath()).toString().replace('\\', '/') to set.name }
                }.toMap()
            })
            today.set(project.provider { java.time.LocalDate.now().toString() })
            marker.set(project.layout.buildDirectory.file("policy-exceptions/verified"))
        }
        project.tasks.named("check").configure { dependsOn(verify) }
    }

    private fun configureSpotBugs(project: Project) {
        project.pluginManager.apply("com.github.spotbugs-base")
        project.extensions.configure(SpotBugsExtension::class.java) {
            toolVersion.set(catalogVersion(project, "spotbugs"))
            effort.set(Effort.MAX)
            reportLevel.set(Confidence.LOW)
            excludeFilter.set(project.rootProject.file(SPOTBUGS_FILTER))
        }

        val main = project.extensions.getByType(SourceSetContainer::class.java).named("main")
        val spotbugsMain = project.tasks.register("spotbugsMain", SpotBugsTask::class.java) {
            excludeFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER))
            sourceDirs.from(main.map { it.allJava.sourceDirectories })
            classDirs.from(main.map { it.output.classesDirs })
            auxClassPaths.from(main.map { it.compileClasspath })
            setIgnoreFailures(false)
            reports {
                create("html") {
                    required.set(true)
                    outputLocation.set(project.layout.buildDirectory.file("reports/spotbugs/main.html"))
                }
            }
        }
        val testSet = project.extensions.getByType(SourceSetContainer::class.java).named("test")
        val spotbugsTest = project.tasks.register("spotbugsTest", SpotBugsTask::class.java) {
            excludeFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER))
            sourceDirs.from(testSet.map { it.allJava.sourceDirectories })
            classDirs.from(testSet.map { it.output.classesDirs })
            auxClassPaths.from(testSet.map { it.compileClasspath })
            ignoreFailures = false
            reports {
                create("html") {
                    required.set(true)
                    outputLocation.set(project.layout.buildDirectory.file("reports/spotbugs/test.html"))
                }
            }
        }
        project.tasks.named("check").configure { dependsOn(spotbugsMain, spotbugsTest) }
    }

    private fun configurePmd(project: Project) {
        val mustRules = project.rootProject.file("config/pmd/must.xml")
        val shouldRules = project.rootProject.file("config/pmd/should.xml")

        project.extensions.configure(PmdExtension::class.java) {
            toolVersion = catalogVersion(project, "pmd")
            ruleSetFiles = project.files(mustRules)
            ruleSets = emptyList()
            rulesMinimumPriority.set(5)
        }

        val sourceSets = project.extensions.getByType(SourceSetContainer::class.java)
        sourceSets.configureEach {
            if (name !in PMD_SOURCE_SETS) return@configureEach

            val sourceSet = this
            val taskName = "pmd${name.replaceFirstChar(Char::uppercase)}Should"
            val shouldTask = project.tasks.register(taskName, Pmd::class.java) {
                group = "verification"
                description = "Reports PMD SHOULD violations in the ${sourceSet.name} Java sources."
                source(sourceSet.allJava)
                classpath = project.files(sourceSet.output, sourceSet.compileClasspath)
                ruleSetFiles = project.files(shouldRules)
                ruleSets = emptyList()
                rulesMinimumPriority.set(5)
                // PMD exposes setConsoleOutput without a getter, so Kotlin property syntax cannot compile.
                @Suppress("UsePropertyAccessSyntax")
                setConsoleOutput(true)
                reports {
                    xml.required.set(true)
                    html.required.set(true)
                }
            }
            project.tasks.named("check").configure { dependsOn(shouldTask) }
            project.tasks.register("pmd${name.replaceFirstChar(Char::uppercase)}All", Pmd::class.java) {
                group = "verification"
                description = "Reports all PMD Java categories in the ${sourceSet.name} sources."
                source(sourceSet.allJava)
                classpath = project.files(sourceSet.output, sourceSet.compileClasspath)
                ruleSetFiles = project.files(project.rootProject.file("config/pmd/all.xml"))
                ruleSets = emptyList()
                rulesMinimumPriority.set(5)
                maxFailures.set(Int.MAX_VALUE)
                reports.xml.required.set(true)
                reports.html.required.set(true)
            }
        }

        project.afterEvaluate {
            for (sourceSet in PMD_SOURCE_SETS) {
                for (suffix in listOf("", "Should", "All")) {
                    val taskName = "pmd${sourceSet.replaceFirstChar(Char::uppercase)}$suffix"
                    val pmdTask = project.tasks.named(taskName, Pmd::class.java)
                    val htmlTask = project.tasks.register("${taskName}HtmlReport") {
                        group = "verification"
                        description = "Renders $taskName XML with rule IDs and violation count."
                        doLast {
                            val task = pmdTask.get()
                            val xml = task.reports.xml.outputLocation.get().asFile
                            val html = task.reports.html.outputLocation.get().asFile
                            if (task.state.skipped && !task.state.upToDate) {
                                xml.delete()
                                html.delete()
                            } else if (xml.exists()) {
                                html.parentFile.mkdirs()
                                val stylesheet = project.rootProject.file("config/pmd/report.xsl")
                                TransformerFactory.newInstance().newTransformer(StreamSource(stylesheet))
                                    .transform(StreamSource(xml), StreamResult(html))
                            } else if (!task.state.skipped) {
                                task.state.rethrowFailure()
                                throw GradleException("$taskName did not produce a PMD XML report")
                            }
                        }
                    }
                    pmdTask.configure {
                        reports.html.required.set(false)
                        doFirst {
                            reports.xml.outputLocation.get().asFile.delete()
                            reports.html.outputLocation.get().asFile.delete()
                        }
                        finalizedBy(htmlTask)
                    }
                }
            }
        }
    }

    private fun catalogVersion(project: Project, alias: String): String =
        project.extensions.getByType(VersionCatalogsExtension::class.java).named("libs").findVersion(alias).get().requiredVersion

    private companion object {
        val PMD_SOURCE_SETS = setOf("main", "test")

        val MUST_ERROR_PRONE_CHECKS = listOf(
            "ArrayEquals",
            "ArrayToString",
            "CatchAndPrintStackTrace",
            "DefaultCharset",
            "DefaultLocale",
            "EnumOrdinal",
            "EqualsIncompatibleType",
            "EqualsHashCode",
            "FloatingPointLiteralPrecision",
            "FutureReturnValueIgnored",
            "IntLongMath",
            "JavaTimeDefaultTimeZone",
            "LockNotBeforeTry",
            "MissingFail",
            "ModifyCollectionInEnhancedForLoop",
            "ModifySourceCollectionInStream",
            "NarrowCalculation",
            "NarrowingCompoundAssignment",
            "NonAtomicVolatileUpdate",
            "SynchronizeOnNonFinalField",
            "TimeUnitConversionChecker",
            "UnusedException",
            "WaitNotInLoop",
        )
    }
}
