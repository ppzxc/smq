import io.github.ppzxc.gradle.policy.GeneratePolicyRuleSets
import io.github.ppzxc.gradle.policy.SPOTBUGS_FILTER
import io.github.ppzxc.gradle.policy.SPOTBUGS_TEST_FILTER
import io.github.ppzxc.gradle.policy.VerifyPolicyExceptions
import java.time.LocalDate

plugins {
    java
}

check(project == rootProject) {
    "smq.policy-exceptions supports the root project only: policy-exceptions.xml paths are root-relative and not filtered per project"
}

val registryFile = rootProject.layout.projectDirectory.file("config/policy/policy-exceptions.xml")
val pmdRuleSet = rootProject.layout.projectDirectory.file("config/pmd/all.xml")

val generate = tasks.register<GeneratePolicyRuleSets>("generatePolicyRuleSets") {
    group = "verification"
    description = "Generates per-source-set PMD rulesets from the scoped policy exceptions."
    registry = registryFile
    ruleSet = pmdRuleSet
    testRuleSet = rootProject.layout.projectDirectory.file("config/pmd/test.xml")
    sourceSets = provider { project.sourceSets.names.toList() }
    outputDir = layout.buildDirectory.dir("policy-exceptions/pmd")
}

afterEvaluate {
    for (sourceSet in sourceSets.names) {
        val generated = generate.flatMap { it.outputDir.file("$sourceSet.xml") }
        tasks.named<Pmd>("pmd${sourceSet.replaceFirstChar(Char::uppercase)}") {
            ruleSetFiles = files(generated)
            inputs.file(pmdRuleSet).withPropertyName("pmdRuleSet").withPathSensitivity(PathSensitivity.NONE)
        }
    }
}

val verify = tasks.register<VerifyPolicyExceptions>("verifyPolicyExceptions") {
    group = "verification"
    description = "Checks that source and configuration suppressions match approved, unexpired policy exceptions."
    registry = registryFile
    rootDir = rootProject.layout.projectDirectory
    spotbugsFilter = rootProject.layout.projectDirectory.file(SPOTBUGS_FILTER)
    spotbugsTestFilter = rootProject.layout.projectDirectory.file(SPOTBUGS_TEST_FILTER)
    sources.from(provider { sourceSets.map { it.allJava } })
    kotlinSources.from(fileTree("build-logic/src") { include("**/*.kt", "**/*.kts") })
    suppressionConfigs.from(
        rootProject.fileTree("config/pmd") { include("*.xml") },
        rootProject.fileTree("config/qodana") { include("*.yaml", "*.yml") },
        rootProject.fileTree("config/errorprone") { include("*.cfg") },
        rootProject.fileTree("config/nullaway") { include("*.cfg") },
        rootProject.fileTree(".") { include(".trivyignore.yaml") },
    )
    sourceSetNames = provider { sourceSets.names.toList() }
    sourceSetOfFile = provider {
        val root = rootProject.projectDir.toPath()
        sourceSets.flatMap { set ->
            set.allJava.files.map { root.relativize(it.toPath().toAbsolutePath()).toString().replace('\\', '/') to set.name }
        }.toMap()
    }
    today = provider { LocalDate.now().toString() }
    marker = layout.buildDirectory.file("policy-exceptions/verified")
}

tasks.check {
    dependsOn(verify)
}
