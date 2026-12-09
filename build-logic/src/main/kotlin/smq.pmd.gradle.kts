import io.github.ppzxc.gradle.PmdTier
import io.github.ppzxc.gradle.catalogLibrary
import io.github.ppzxc.gradle.catalogVersion
import javax.xml.transform.TransformerFactory
import javax.xml.transform.stream.StreamResult
import javax.xml.transform.stream.StreamSource

plugins {
    java
    pmd
}

val pmdSourceSets = setOf("main", "test")
val mustTaskNames = pmdSourceSets.map(PmdTier.MUST::taskName).toSet()

tasks.withType<Pmd>().configureEach {
    exclude("**/module-info.java")
    if (name in mustTaskNames) {
        incrementalAnalysis = false
    }
}

dependencies {
    pmd(catalogLibrary("pmd-ant"))
    pmd(catalogLibrary("pmd-java"))
}

pmd {
    toolVersion = catalogVersion("pmd")
    ruleSetFiles = files(rootProject.file(PmdTier.MUST.baseRuleSetPath))
    ruleSets = emptyList()
    rulesMinimumPriority = 5
}

private fun registerPmdTask(
    sourceSet: SourceSet,
    tier: PmdTier,
    taskDescription: String,
    configure: Pmd.() -> Unit,
) = tasks.register<Pmd>(tier.taskName(sourceSet.name)) {
    group = "verification"
    description = taskDescription
    source(sourceSet.allJava)
    classpath = files(sourceSet.output, sourceSet.compileClasspath)
    ruleSetFiles = files(rootProject.file(tier.baseRuleSetPath))
    ruleSets = emptyList()
    rulesMinimumPriority = 5
    reports.xml.required = true
    configure()
}

sourceSets.configureEach {
    if (name !in pmdSourceSets) return@configureEach

    val shouldTask = registerPmdTask(
        this,
        PmdTier.SHOULD,
        "Reports PMD SHOULD violations in the $name Java sources.",
    ) {
        isConsoleOutput = true
    }
    tasks.check { dependsOn(shouldTask) }

    registerPmdTask(
        this,
        PmdTier.ALL,
        "Reports all PMD Java categories in the $name sources.",
    ) {
        maxFailures = Int.MAX_VALUE
    }
}

afterEvaluate {
    for (sourceSet in pmdSourceSets) {
        for (tier in PmdTier.entries) {
            val taskName = tier.taskName(sourceSet)
            val pmdTask = tasks.named<Pmd>(taskName)
            val htmlTask = tasks.register("${taskName}HtmlReport") {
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
                        val stylesheet = rootProject.file("config/pmd/report.xsl")
                        TransformerFactory.newInstance().newTransformer(StreamSource(stylesheet))
                            .transform(StreamSource(xml), StreamResult(html))
                    } else if (!task.state.skipped) {
                        task.state.rethrowFailure()
                        throw GradleException("$taskName did not produce a PMD XML report")
                    }
                }
            }
            pmdTask.configure {
                reports.html.required = false
                doFirst {
                    reports.xml.outputLocation.get().asFile.delete()
                    reports.html.outputLocation.get().asFile.delete()
                }
                finalizedBy(htmlTask)
            }
        }
    }
}
