package io.github.ppzxc.gradle.policy

import java.time.LocalDate
import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.ListProperty
import org.gradle.api.provider.MapProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.Internal
import org.gradle.api.tasks.OutputDirectory
import org.gradle.api.tasks.OutputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction

abstract class VerifyPolicyExceptions : DefaultTask() {
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val registry: RegularFileProperty

    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val spotbugsFilter: RegularFileProperty

    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val spotbugsTestFilter: RegularFileProperty

    @get:InputFiles
    @get:PathSensitive(PathSensitivity.ABSOLUTE)
    abstract val sources: ConfigurableFileCollection

    @get:InputFiles
    @get:PathSensitive(PathSensitivity.RELATIVE)
    abstract val kotlinSources: ConfigurableFileCollection

    @get:Input
    abstract val sourceSetNames: ListProperty<String>

    @get:Input
    abstract val sourceSetOfFile: MapProperty<String, String>

    @get:Input
    abstract val today: Property<String>

    @get:Internal
    abstract val rootDir: DirectoryProperty

    @get:OutputFile
    abstract val marker: RegularFileProperty

    @TaskAction
    fun verify() {
        val root = rootDir.get().asFile.toPath()
        val files = sources.files.associateBy { root.relativize(it.toPath().toAbsolutePath()).toString().replace('\\', '/') }
        val owners = sourceSetOfFile.get()
        val scan = SuppressionScanner.scan(files) { owners.getValue(it) }
        val kotlinFiles = kotlinSources.files.associateBy { root.relativize(it.toPath().toAbsolutePath()).toString().replace('\\', '/') }
        val kotlinScan = KotlinSuppressionScanner.scan(kotlinFiles)
        val parsed = PolicyRegistryParser.parse(registry.get().asFile)
        val filterProblems = mutableListOf<String>()
        val matches = SpotBugsFilterParser.parse(spotbugsFilter.get().asFile, filterProblems, MAIN_SOURCE_SET) +
            SpotBugsFilterParser.parse(spotbugsTestFilter.get().asFile, filterProblems, TEST_SOURCE_SET)
        val problems = buildList {
            addAll(scan.problems)
            addAll(kotlinScan.problems)
            addAll(filterProblems)
            addAll(PolicyVerifier.verify(parsed, scan.found + kotlinScan.found, LocalDate.parse(today.get()), sourceSetNames.get().toSet(), matches))
        }
        if (problems.isNotEmpty()) {
            throw GradleException(
                "Policy exception registry (${registry.get().asFile.name}) is out of sync:\n" +
                    problems.joinToString("\n") { "  - $it" },
            )
        }
        marker.get().asFile.apply {
            parentFile.mkdirs()
            writeText("ok\n")
        }
    }
}

abstract class GeneratePolicyRuleSets : DefaultTask() {
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val registry: RegularFileProperty

    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val must: RegularFileProperty

    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val should: RegularFileProperty

    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val all: RegularFileProperty

    @get:Input
    abstract val sourceSets: ListProperty<String>

    @get:OutputDirectory
    abstract val outputDir: DirectoryProperty

    @TaskAction
    fun generate() {
        val scoped = PolicyRegistryParser.parse(registry.get().asFile).scoped
        val dir = outputDir.get().asFile.apply { mkdirs() }
        val bases = mapOf("must" to must, "should" to should, "all" to all)
        for (sourceSet in sourceSets.get()) {
            val excludes = scoped.filter { it.sourceSet == sourceSet && it.approval.rule.startsWith("PMD.") }
                .joinToString("") { "        <exclude name=\"${it.approval.rule.removePrefix("PMD.")}\" />\n" }
            for ((kind, base) in bases) {
                val ref = base.get().asFile.absolutePath
                java.io.File(dir, "$sourceSet-$kind.xml").writeText(
                    """
                    |<?xml version="1.0"?>
                    |<ruleset name="$sourceSet $kind" xmlns="http://pmd.sourceforge.net/ruleset/2.0.0"
                    |         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                    |         xsi:schemaLocation="http://pmd.sourceforge.net/ruleset/2.0.0 https://pmd.sourceforge.io/ruleset_2_0_0.xsd">
                    |    <description>Generated from config/policy/policy-exceptions.xml. Do not edit.</description>
                    |    <rule ref="$ref">
                    |$excludes    </rule>
                    |</ruleset>
                    |
                    """.trimMargin(),
                )
            }
        }
    }
}
