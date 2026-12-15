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
    testImplementation("org.eclipse.jdt:org.eclipse.jdt.core:3.47.0")
    testImplementation("net.jqwik:jqwik:1.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.check {
    dependsOn(gradle.includedBuild("build-logic").task(":test"))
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
