package io.github.ppzxc.gradle

import javax.xml.transform.TransformerFactory
import javax.xml.transform.stream.StreamResult
import javax.xml.transform.stream.StreamSource
import org.gradle.api.GradleException
import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.quality.Pmd
import org.gradle.api.plugins.quality.PmdExtension
import org.gradle.api.tasks.SourceSetContainer

internal fun configurePmd(project: Project) {
    project.tasks.withType(Pmd::class.java).configureEach {
        if (!name.endsWith("Comments")) exclude("**/module-info.java")
        if (name in setOf("pmdMain", "pmdTest")) {
            incrementalAnalysis.set(false)
        }
    }

    val catalog = project.extensions.getByType(VersionCatalogsExtension::class.java).named("libs")
    project.dependencies.add("pmd", catalog.findLibrary("pmd-ant").get())
    project.dependencies.add("pmd", catalog.findLibrary("pmd-java").get())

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

private val PMD_SOURCE_SETS = setOf("main", "test")
