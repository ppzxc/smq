import org.jetbrains.qodana.tasks.QodanaScanTask

plugins {
    id("org.jetbrains.qodana")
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

tasks.named<QodanaScanTask>("qodanaScan") {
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
