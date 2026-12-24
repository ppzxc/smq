import io.github.ppzxc.gradle.catalogLibrary
import io.github.ppzxc.gradle.catalogVersion
import javax.xml.transform.TransformerFactory
import javax.xml.transform.stream.StreamResult
import javax.xml.transform.stream.StreamSource

plugins {
    java
    pmd
}

dependencies {
    pmd(catalogLibrary("pmd-ant"))
    pmd(catalogLibrary("pmd-java"))
}

pmd {
    toolVersion = catalogVersion("pmd")
    ruleSetFiles = files(rootProject.file("config/pmd/all.xml"))
    ruleSets = emptyList()
    rulesMinimumPriority = 5
}

afterEvaluate {
    tasks.withType<Pmd>().names.forEach { taskName ->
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
            exclude("**/module-info.java")
            incrementalAnalysis = false
            isConsoleOutput = true
            reports.xml.required = true
            reports.html.required = false
            doFirst {
                reports.xml.outputLocation.get().asFile.delete()
                reports.html.outputLocation.get().asFile.delete()
            }
            finalizedBy(htmlTask)
        }
    }
}
