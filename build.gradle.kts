import com.vanniktech.maven.publish.JavadocJar
import com.vanniktech.maven.publish.JavaLibrary
import com.vanniktech.maven.publish.SourcesJar
import java.lang.module.ModuleFinder
import java.lang.reflect.Modifier
import java.util.zip.ZipFile
import org.gradle.plugins.signing.SigningExtension
import org.gradle.external.javadoc.StandardJavadocDocletOptions

plugins {
    `java-library`
    jacoco
    id("com.vanniktech.maven.publish") version "0.37.0"
    id("smq.java-quality")
    id("org.cyclonedx.bom") version "3.6.1"
    id("org.jetbrains.qodana") version "2026.3.1"
    id("info.solidsoft.pitest") version "1.19.0"
    id("me.champeau.gradle.japicmp") version "0.4.6"
}

group = "io.github.ppzxc"
// 버전은 하드코딩한다. main은 항상 다음 패치-SNAPSHOT이고, 릴리스 PR에서만 바꾼다.
version = "0.1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.xerial:sqlite-jdbc:3.54.1.0")
    compileOnlyApi(libs.jspecify)

    testCompileOnly(libs.jspecify)
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.eclipse.jdt:org.eclipse.jdt.core:3.44.0")
    testImplementation("net.jqwik:jqwik:1.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.javadoc {
    (options as StandardJavadocDocletOptions).apply {
        addStringOption("Xdoclint:all,-missing", "-quiet")
        addBooleanOption("Werror", true)
        encoding = "UTF-8"
    }
}

tasks.jar {
    manifest.attributes["Implementation-Version"] = project.version
}

val minimumLineCoverage = "0.96".toBigDecimal()
val minimumBranchCoverage = "0.91".toBigDecimal()

jacoco {
    toolVersion = libs.versions.jacoco.get()
}

tasks.test {
    finalizedBy(tasks.jacocoTestReport)
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required.set(true)
        html.required.set(true)
    }
}

tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        rule {
            limit {
                counter = "LINE"
                value = "COVEREDRATIO"
                minimum = minimumLineCoverage
            }
            limit {
                counter = "BRANCH"
                value = "COVEREDRATIO"
                minimum = minimumBranchCoverage
            }
        }
    }
}

// Published artifacts contain only main outputs and keep dependencies external.
val verifyPublishedJarBoundary = tasks.register("verifyPublishedJarBoundary") {
    group = "verification"
    val jars = tasks.jar.get().archiveFile
    val sources = tasks.named<Jar>("sourcesJar").get().archiveFile
    val testSources = sourceSets["test"].allSource
    val testOutput = sourceSets["test"].output.asFileTree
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

class PublicApiClassFilter : japicmp.filter.ClassFilter {
    companion object {
        const val PACKAGE = "io.github.ppzxc.smq"
    }

    override fun matches(type: javassist.CtClass): Boolean =
        type.packageName == PACKAGE && generateSequence(type) { it.declaringClass }.all {
            Modifier.isPublic(it.modifiers) || Modifier.isProtected(it.modifiers)
        }
}

class SourceIncompatibleRule : me.champeau.gradle.japicmp.report.stdrules.AbstractRecordingSeenMembers() {
    override fun maybeAddViolation(member: japicmp.model.JApiCompatibility): me.champeau.gradle.japicmp.report.Violation? =
        if (member.isSourceCompatible) null
        else me.champeau.gradle.japicmp.report.Violation.error(member, "Not source compatible")
}

val apiBaselineVersion = providers.gradleProperty("apiBaselineVersion").orElse("0.0.1").get()
val apiBaselineJar = layout.buildDirectory.file("api-baseline/smq-$apiBaselineVersion.jar")
val downloadApiBaseline = tasks.register("downloadApiBaseline") {
    outputs.file(apiBaselineJar)
    doLast {
        val target = apiBaselineJar.get().asFile
        target.parentFile.mkdirs()
        uri("https://repo.maven.apache.org/maven2/io/github/ppzxc/smq/$apiBaselineVersion/smq-$apiBaselineVersion.jar")
            .toURL().openStream().use { input -> target.outputStream().use(input::copyTo) }
    }
}
val apiCompatibility = tasks.register<me.champeau.gradle.japicmp.JapicmpTask>("apiCompatibility") {
    dependsOn(downloadApiBaseline)
    oldClasspath.from(apiBaselineJar)
    oldArchives.from(apiBaselineJar)
    newClasspath.from(tasks.jar)
    newArchives.from(tasks.jar)
    addIncludeFilter(PublicApiClassFilter::class.java)
    failOnSourceIncompatibility = false
    failOnModification = false
    ignoreMissingClasses = true
    txtOutputFile = layout.buildDirectory.file("reports/api-compatibility.txt").get().asFile
    richReport {
        addSetupRule(me.champeau.gradle.japicmp.report.stdrules.RecordSeenMembersSetup::class.java)
        addRule(me.champeau.gradle.japicmp.report.stdrules.BinaryIncompatibleRule::class.java)
        addRule(SourceIncompatibleRule::class.java)
    }
}

tasks.check {
    dependsOn(verifyPublishedJarBoundary, tasks.jacocoTestCoverageVerification, tasks.javadoc)
}

tasks.check {
    dependsOn(gradle.includedBuild("build-logic").task(":test"))
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    inputs.files(sourceSets["main"].allJava, sourceSets["test"].allJava)
        .withPropertyName("javaSourcesCheckedByCommentPolicy")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

// 스키마 견본을 다시 만드는 수동 작업. 평소 빌드와 테스트는 이 작업을 돌리지 않는다.
tasks.register<JavaExec>("generateSchemaSample") {
    group = "verification"
    description = "현재 스키마 버전의 견본을 다시 만든다"
    classpath = sourceSets["test"].runtimeClasspath
    mainClass = "io.github.ppzxc.smq.SchemaSampleGenerator"
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

// 서명은 항상 켜 두되(키가 있으면 로컬이든 CI든 서명한다), 키가 없을 때 실패하는 곳은 Central 업로드 경로뿐이다.
// 그래야 릴리스 버전(비 SNAPSHOT)에서도 키 없는 publishToMavenLocal이 성공한다.
afterEvaluate {
    extensions.configure<SigningExtension> {
        setRequired(provider {
            gradle.taskGraph.allTasks.any { it.name.contains("MavenCentral") }
        })
    }
}

mavenPublishing {
    configure(JavaLibrary(javadocJar = JavadocJar.Javadoc(), sourcesJar = SourcesJar.Sources()))
    // USER_MANAGED: 업로드까지만 하고 공개(Publish)는 사람이 Portal에서 누른다.
    publishToMavenCentral(automaticRelease = false)
    // 조건 없이 켠다. 로컬 signing.* 키링과 CI signingInMemoryKey를 모두 받는다.
    signAllPublications()

    pom {
        name = "smq"
        description = "청크로 꺼내 ACK/NACK하는 재시도 가능한 내구성 큐 라이브러리"
        url = "https://github.com/ppzxc/smq"
        licenses {
            license {
                name = "MIT License"
                url = "https://opensource.org/licenses/MIT"
                distribution = "repo"
            }
        }
        developers {
            developer {
                id = "ppzxc"
                name = "ppzxc"
                url = "https://github.com/ppzxc"
            }
        }
        scm {
            url = "https://github.com/ppzxc/smq"
            connection = "scm:git:git://github.com/ppzxc/smq.git"
            developerConnection = "scm:git:ssh://git@github.com/ppzxc/smq.git"
        }
    }
}

// check에 연결하지 않는다. 시간 측정용 POC라 ./gradlew qodanaScan으로만 돌린다(#287).
// 컨테이너의 Qodana가 같은 디렉터리에서 Gradle을 import하면 호스트 Gradle이 쥔 .gradle 락과 부딪혀 실패하므로, 복사본을 스캔한다.
val qodanaProject = layout.buildDirectory.dir("qodana/project")
val stageQodanaProject = tasks.register<Sync>("stageQodanaProject") {
    from(projectDir) {
        exclude(".git/**", ".idea/**", ".qodana/**", ".vscode/**", ".claude/**", "out/**")
        exclude("**/build/**", "**/.gradle/**", "**/.kotlin/**")
    }
    into(qodanaProject)
}
tasks.named<org.jetbrains.qodana.tasks.QodanaScanTask>("qodanaScan") {
    dependsOn(stageQodanaProject)
    projectDir = qodanaProject.get().asFile
    resultsDir = layout.buildDirectory.dir("qodana/results").get().asFile
    cacheDir = layout.buildDirectory.dir("qodana/cache").get().asFile
    arguments.set(buildList {
        addAll(listOf("--config", "config/qodana/qodana.yaml"))
        providers.gradleProperty("qodanaFailThreshold").orNull?.let { threshold ->
            addAll(listOf("--fail-threshold", threshold))
        }
    })
}

// PIT는 check에 묶지 않는다(ADR-0022). 영역마다 따로 돌려 시간을 나눈다: ./gradlew pitest -PpitArea=sqlite
data class PitArea(val classes: Set<String>, val tests: Set<String>, val threshold: Int)

val pitAreas = mapOf(
    "core" to PitArea(
        setOf(
            "io.github.ppzxc.smq.DefaultSmq", "io.github.ppzxc.smq.BuilderSettings",
            "io.github.ppzxc.smq.Smq*", "io.github.ppzxc.smq.Validation",
            "io.github.ppzxc.smq.Message*", "io.github.ppzxc.smq.OutgoingMessage",
            "io.github.ppzxc.smq.QueueOptions*", "io.github.ppzxc.smq.QueueCounts",
            "io.github.ppzxc.smq.Outcome*", "io.github.ppzxc.smq.Settlement*",
            "io.github.ppzxc.smq.Chunk*", "io.github.ppzxc.smq.Extension",
            "io.github.ppzxc.smq.ListenerOptions*", "io.github.ppzxc.smq.Durability",
            "io.github.ppzxc.smq.*Exception",
            "io.github.ppzxc.smq.Queue", "io.github.ppzxc.smq.ListenerObserver*",
            "io.github.ppzxc.smq.MessageHandler", "io.github.ppzxc.smq.AsyncMessageHandler",
            "io.github.ppzxc.smq.storage.ChangeHint", "io.github.ppzxc.smq.storage.ConditionChangeHint",
            "io.github.ppzxc.smq.storage.DeadLetters*", "io.github.ppzxc.smq.storage.Disposition*",
            "io.github.ppzxc.smq.storage.Extended", "io.github.ppzxc.smq.storage.LeaseToken",
            "io.github.ppzxc.smq.storage.NewMessage", "io.github.ppzxc.smq.storage.PullResult*",
            "io.github.ppzxc.smq.storage.Result*", "io.github.ppzxc.smq.storage.Storage",
        ),
        setOf(
            "io.github.ppzxc.smq.ArgumentChecksTest", "io.github.ppzxc.smq.BuilderSmokeTest",
            "io.github.ppzxc.smq.InMemorySmqTest", "io.github.ppzxc.smq.OutgoingMessagePropertiesTest",
            "io.github.ppzxc.smq.storage.StorageContractMemoryTest",
            "io.github.ppzxc.smq.storage.PullResultTest",
        ),
        85,
    ),
    "memory" to PitArea(
        setOf("io.github.ppzxc.smq.storage.memory.*"),
        setOf(
            "io.github.ppzxc.smq.storage.StorageContractMemoryTest",
            "io.github.ppzxc.smq.InMemorySmqTest",
            "io.github.ppzxc.smq.SmqConformanceTest",
        ),
        95,
    ),
    "sqlite" to PitArea(
        setOf("io.github.ppzxc.smq.storage.sqlite.*"),
        setOf(
            "io.github.ppzxc.smq.storage.StorageContractSqliteTest",
            "io.github.ppzxc.smq.storage.sqlite.*",
            "io.github.ppzxc.smq.SqliteSnapshotTest",
            "io.github.ppzxc.smq.SqliteSingleProcessLockTest",
        ),
        89,
    ),
    "queue" to PitArea(
        setOf("io.github.ppzxc.smq.DefaultQueue", "io.github.ppzxc.smq.PullWaiter"),
        setOf(
            "io.github.ppzxc.smq.DefaultQueueTest",
            "io.github.ppzxc.smq.PullWaiterTest",
            "io.github.ppzxc.smq.InMemorySmqTest",
            "io.github.ppzxc.smq.SmqConformanceTest",
        ),
        88,
    ),
    "listener" to PitArea(
        setOf("io.github.ppzxc.smq.QueueListener"),
        setOf("io.github.ppzxc.smq.QueueListenerTest"),
        74,
    ),
)
val pitArea = pitAreas.getValue(providers.gradleProperty("pitArea").orElse("memory").get())

pitest {
    pitestVersion = "1.30.2"
    junit5PluginVersion = "1.2.3"
    targetClasses = pitArea.classes
    targetTests = pitArea.tests
    mutationThreshold = pitArea.threshold
    // StopAfterTimeout은 첫 시간 제한 뒤 나머지 테스트를 건너뛴다. 무한 반복 변이체가 이후 변이체의 판정을 가리지 않게 끈다.
    jvmArgs = listOf("-Djunit.jupiter.extensions.autodetection.enabled=false")
    threads = 4
    outputFormats = setOf("HTML", "XML")
    timestampedReports = false
}
