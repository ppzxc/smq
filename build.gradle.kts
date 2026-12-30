import org.gradle.process.CommandLineArgumentProvider

plugins {
    `java-library`
    id("smq.java-quality")
    id("smq.jacoco")
    id("smq.publishing")
    id("smq.api-compatibility")
    id("smq.qodana")
    id("smq.pitest")
    id("org.cyclonedx.bom") version "3.6.1"
}

group = "io.github.ppzxc"
// 버전은 하드코딩한다. main은 항상 다음 패치-SNAPSHOT이고, 릴리스 PR에서만 바꾼다.
version = "0.1.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.xerial:sqlite-jdbc:3.55.0.0")
    compileOnlyApi(libs.jspecify)

    testCompileOnly(libs.jspecify)
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.eclipse.jdt:org.eclipse.jdt.core:3.48.0")
    testImplementation("net.jqwik:jqwik:1.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val verification = sourceSets.create("verification") {
    java.srcDir("verification/src/main/java")
    compileClasspath += sourceSets.main.get().output + configurations.runtimeClasspath.get()
    runtimeClasspath += sourceSets.main.get().output + configurations.runtimeClasspath.get()
}

tasks.check {
    dependsOn(gradle.includedBuild("build-logic").task(":test"))
}

dependencies {
    "verificationCompileOnly"(libs.jspecify)
}

val verificationReports = layout.buildDirectory.dir("reports/verification")

tasks.register<JavaExec>("soak") {
    group = "verification"
    description = "Runs the SQLite soak and stress workload outside check."
    classpath = verification.runtimeClasspath
    mainClass = "io.github.ppzxc.smq.verification.SoakMain"
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    val report = providers.gradleProperty("soakReport")
        .orElse(verificationReports.map { it.file("soak.json").asFile.absolutePath })
    val data = providers.gradleProperty("soakData")
        .orElse(layout.buildDirectory.dir("verification/soak-data").map { it.asFile.absolutePath })
    args(providers.gradleProperty("soakSeconds").orElse("60").get(), report.get(), data.get())
    outputs.upToDateWhen { false }
}

tasks.register<JavaExec>("benchmark") {
    group = "verification"
    description = "Runs the macro performance baseline outside check."
    classpath = verification.runtimeClasspath
    mainClass = "io.github.ppzxc.smq.verification.BenchmarkMain"
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    val report = providers.gradleProperty("benchmarkReport")
        .orElse(verificationReports.map { it.file("benchmark.json").asFile.absolutePath })
    val data = providers.gradleProperty("benchmarkData")
        .orElse(layout.buildDirectory.dir("verification/benchmark-data").map { it.asFile.absolutePath })
    args(providers.gradleProperty("benchmarkSeconds").orElse("2").get(), report.get(), data.get())
    outputs.upToDateWhen { false }
}

val consumerApiClasspath = configurations.create("consumerApiClasspath") {
    isCanBeConsumed = false
    isCanBeResolved = true
    extendsFrom(configurations.named("apiElements").get())
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    jvmArgumentProviders.add(CommandLineArgumentProvider {
        listOf("-Dsmq.consumer.api.classpath=${consumerApiClasspath.asPath}")
    })
    inputs.files(consumerApiClasspath)
        .withPropertyName("consumerApiClasspath")
        .withPathSensitivity(PathSensitivity.NONE)
    inputs.files(sourceSets["main"].allJava, sourceSets["test"].allJava)
        .withPropertyName("javaSourcesCheckedByCommentPolicy")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.files(
        "AGENTS.md",
        "README.md",
        "README.ko.md",
        "GLOSSARY.md",
        fileTree("docs"),
        fileTree(".agents"),
    )
        .withPropertyName("documentationCheckedByTests")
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
