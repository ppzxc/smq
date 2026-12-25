import japicmp.filter.ClassFilter
import japicmp.model.JApiCompatibility
import java.lang.module.ModuleFinder
import java.lang.reflect.Modifier
import java.util.zip.ZipFile
import javassist.CtClass
import me.champeau.gradle.japicmp.JapicmpTask
import me.champeau.gradle.japicmp.report.Violation
import me.champeau.gradle.japicmp.report.stdrules.AbstractRecordingSeenMembers
import me.champeau.gradle.japicmp.report.stdrules.BinaryIncompatibleRule
import me.champeau.gradle.japicmp.report.stdrules.RecordSeenMembersSetup

plugins {
    java
    id("me.champeau.gradle.japicmp")
}

// Published artifacts contain only main outputs and keep dependencies external.
val verifyPublishedJarBoundary = tasks.register("verifyPublishedJarBoundary") {
    group = "verification"
    val jars = tasks.jar.flatMap { it.archiveFile }
    val sources = tasks.named<Jar>("sourcesJar").flatMap { it.archiveFile }
    val testSources = sourceSets.test.get().allSource
    val testOutput = sourceSets.test.get().output.asFileTree
    dependsOn(tasks.jar, tasks.named("sourcesJar"), tasks.testClasses)
    doLast {
        val exports = ModuleFinder.of(jars.get().asFile.toPath()).findAll().single().descriptor().exports()
        check(exports.filterNot { it.isQualified }.map { it.source() }.toSet() == setOf(PublicApiClassFilter.PACKAGE)) {
            "모듈의 공개 패키지와 API 호환성 검사의 대상 패키지가 다르다: $exports"
        }
        val testEntries = buildSet {
            (testSources + testOutput).visit { if (!isDirectory) add(relativePath.pathString) }
        }
        val dependencyPrefixes = listOf("org/junit/", "org/xerial/", "org/sqlite/")
        val versionPrefix = Regex("^META-INF/versions/\\d+/")
        listOf(jars.get().asFile, sources.get().asFile).forEach { jar ->
            val entries = ZipFile(jar).use { z -> z.entries().toList().map { it.name } }
            check(entries.any { it.endsWith("smq/Smq.class") || it.endsWith("smq/Smq.java") }) { "${jar.name}에 main 항목이 없다" }
            val bad = entries.filter {
                val entry = it.replaceFirst(versionPrefix, "")
                entry in testEntries || dependencyPrefixes.any { prefix -> entry.startsWith(prefix) }
            }
            check(bad.isEmpty()) { "${jar.name}에 테스트 또는 의존성 항목이 들어 있다: $bad" }
        }
    }
}

class PublicApiClassFilter : ClassFilter {
    companion object {
        const val PACKAGE = "io.github.ppzxc.smq"
    }

    override fun matches(type: CtClass): Boolean =
        type.packageName == PACKAGE && generateSequence(type) { it.declaringClass }.all {
            Modifier.isPublic(it.modifiers) || Modifier.isProtected(it.modifiers)
        }
}

class SourceIncompatibleRule : AbstractRecordingSeenMembers() {
    override fun maybeAddViolation(member: JApiCompatibility): Violation? =
        if (member.isSourceCompatible) null
        else Violation.error(member, "Not source compatible")
}

val apiBaselineVersion = providers.gradleProperty("apiBaselineVersion").orElse("0.0.1").get()
val releasedBaselineJar = layout.buildDirectory.file("api-baseline/smq-$apiBaselineVersion.jar")
val downloadApiBaseline = tasks.register("downloadApiBaseline") {
    outputs.file(releasedBaselineJar)
    doLast {
        val target = releasedBaselineJar.get().asFile
        target.parentFile.mkdirs()
        uri("https://repo.maven.apache.org/maven2/io/github/ppzxc/smq/$apiBaselineVersion/smq-$apiBaselineVersion.jar")
            .toURL().openStream().use { input -> target.outputStream().use(input::copyTo) }
    }
}

val apiBaseline = files(providers.gradleProperty("apiBaselineJar").orNull ?: downloadApiBaseline)

tasks.register<JapicmpTask>("apiCompatibility") {
    oldClasspath.from(apiBaseline)
    oldArchives.from(apiBaseline)
    newClasspath.from(tasks.jar)
    newArchives.from(tasks.jar)
    addIncludeFilter(PublicApiClassFilter::class.java)
    failOnSourceIncompatibility = false
    failOnModification = false
    ignoreMissingClasses = true
    txtOutputFile = layout.buildDirectory.file("reports/api-compatibility.txt").get().asFile
    richReport {
        addSetupRule(RecordSeenMembersSetup::class.java)
        addRule(BinaryIncompatibleRule::class.java)
        addRule(SourceIncompatibleRule::class.java)
    }
}

tasks.check {
    dependsOn(verifyPublishedJarBoundary)
}
