package io.github.ppzxc.gradle

import io.github.ppzxc.gradle.policy.GeneratePolicyRuleSets
import io.github.ppzxc.gradle.policy.SPOTBUGS_FILTER
import io.github.ppzxc.gradle.policy.SPOTBUGS_TEST_FILTER
import io.github.ppzxc.gradle.policy.VerifyPolicyExceptions
import org.gradle.api.Project
import org.gradle.api.plugins.quality.Pmd
import org.gradle.api.tasks.SourceSetContainer

internal fun configurePolicyExceptions(project: Project) {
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
        description = "Checks that Java and Kotlin suppressions match approved, unexpired policy exceptions."
        this.registry.set(registry)
        rootDir.set(project.rootProject.layout.projectDirectory)
        spotbugsFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER))
        spotbugsTestFilter.set(project.rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER))
        sources.from(project.provider { sourceSets.map { it.allJava } })
        kotlinSources.from(project.fileTree("build-logic/src") { include("**/*.kt") })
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
