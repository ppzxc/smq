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

tasks.withType<Pmd>().configureEach {
    if (!name.endsWith("Comments")) exclude("**/module-info.java")
    if (name in setOf("pmdMain", "pmdTest")) {
        incrementalAnalysis = false
    }
}

dependencies {
    pmd(catalogLibrary("pmd-ant"))
    pmd(catalogLibrary("pmd-java"))
}

val mustRules = rootProject.file("config/pmd/must.xml")
val shouldRules = rootProject.file("config/pmd/should.xml")

pmd {
    toolVersion = catalogVersion("pmd")
    ruleSetFiles = files(mustRules)
    ruleSets = emptyList()
    rulesMinimumPriority = 5
}

sourceSets.configureEach {
    if (name !in pmdSourceSets) return@configureEach

    val sourceSet = this
    val capitalized = name.replaceFirstChar(Char::uppercase)
    val shouldTask = tasks.register<Pmd>("pmd${capitalized}Should") {
        group = "verification"
        description = "Reports PMD SHOULD violations in the ${sourceSet.name} Java sources."
        source(sourceSet.allJava)
        classpath = files(sourceSet.output, sourceSet.compileClasspath)
        ruleSetFiles = files(shouldRules)
        ruleSets = emptyList()
        rulesMinimumPriority = 5
        isConsoleOutput = true
        reports {
            xml.required = true
            html.required = true
        }
    }
    tasks.check { dependsOn(shouldTask) }

    tasks.register<Pmd>("pmd${capitalized}All") {
        group = "verification"
        description = "Reports all PMD Java categories in the ${sourceSet.name} sources."
        source(sourceSet.allJava)
        classpath = files(sourceSet.output, sourceSet.compileClasspath)
        ruleSetFiles = files(rootProject.file("config/pmd/all.xml"))
        ruleSets = emptyList()
        rulesMinimumPriority = 5
        maxFailures = Int.MAX_VALUE
        reports.xml.required = true
        reports.html.required = true
    }
}

afterEvaluate {
    for (sourceSet in pmdSourceSets) {
        for (suffix in listOf("", "Should", "All")) {
            val taskName = "pmd${sourceSet.replaceFirstChar(Char::uppercase)}$suffix"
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
