plugins {
    java
    id("info.solidsoft.pitest")
}

// PIT는 check에 묶지 않는다(ADR-0022). 영역마다 따로 돌려 시간을 나눈다: ./gradlew pitest -PpitArea=sqlite
data class PitArea(val classes: Set<String>, val tests: Set<String>, val threshold: Int)

val pitAreas = mapOf(
    "core" to PitArea(
        setOf(
            "io.github.ppzxc.smq.DefaultSmq", "io.github.ppzxc.smq.BuilderSettings",
            "io.github.ppzxc.smq.Smq*", "io.github.ppzxc.smq.Validation",
            "io.github.ppzxc.smq.Message*", "io.github.ppzxc.smq.OutgoingMessage",
            "io.github.ppzxc.smq.Payload",
            "io.github.ppzxc.smq.QueueOptions*", "io.github.ppzxc.smq.QueueCounts",
            "io.github.ppzxc.smq.Outcome*", "io.github.ppzxc.smq.Settlement*",
            "io.github.ppzxc.smq.Chunk*", "io.github.ppzxc.smq.Extension",
            "io.github.ppzxc.smq.ListenerOptions*",
            "io.github.ppzxc.smq.*Exception",
            "io.github.ppzxc.smq.Queue", "io.github.ppzxc.smq.ListenerObserver*",
            "io.github.ppzxc.smq.MessageHandler", "io.github.ppzxc.smq.AsyncMessageHandler",
            "io.github.ppzxc.smq.storage.ChangeHint", "io.github.ppzxc.smq.storage.ConditionChangeHint",
            "io.github.ppzxc.smq.storage.DeadLetters*", "io.github.ppzxc.smq.storage.Disposition*",
            "io.github.ppzxc.smq.storage.Extended", "io.github.ppzxc.smq.storage.LeaseToken",
            "io.github.ppzxc.smq.storage.PullResult*",
            "io.github.ppzxc.smq.storage.Result*", "io.github.ppzxc.smq.storage.Storage",
        ),
        setOf(
            "io.github.ppzxc.smq.ArgumentChecksTest", "io.github.ppzxc.smq.BuilderSmokeTest",
            "io.github.ppzxc.smq.InMemorySmq*Test", "io.github.ppzxc.smq.MessageTest",
            "io.github.ppzxc.smq.OutgoingMessagePropertiesTest", "io.github.ppzxc.smq.PayloadTest",
            "io.github.ppzxc.smq.QueueDeclarationConflictExceptionTest",
            "io.github.ppzxc.smq.storage.StorageContract*MemoryTest",
            "io.github.ppzxc.smq.storage.PullResultTest",
        ),
        85,
    ),
    "memory" to PitArea(
        setOf("io.github.ppzxc.smq.storage.memory.*"),
        setOf(
            "io.github.ppzxc.smq.storage.StorageContractMemoryTest",
            "io.github.ppzxc.smq.storage.*MemoryTest",
            "io.github.ppzxc.smq.InMemorySmq*Test",
        ),
        95,
    ),
    "sqlite" to PitArea(
        setOf("io.github.ppzxc.smq.storage.sqlite.*"),
        setOf(
            "io.github.ppzxc.smq.storage.StorageContract*SqliteTest",
            "io.github.ppzxc.smq.storage.sqlite.*",
            "io.github.ppzxc.smq.SqliteSnapshotTest",
            "io.github.ppzxc.smq.SqliteSingleProcessLockTest",
            "io.github.ppzxc.smq.SqliteSmqCapacityTest",
            "io.github.ppzxc.smq.SqliteSmqQueueAlterTest",
            "io.github.ppzxc.smq.SqliteSmqQueueDeletionTest",
            "io.github.ppzxc.smq.SqliteSmqQueueLeaseTest",
            "io.github.ppzxc.smq.SqliteSmqQueuePurgeTest",
            "io.github.ppzxc.smq.SqliteSmqRedriveTest",
            "io.github.ppzxc.smq.SqliteSmqSettleTest",
        ),
        90,
    ),
    "queue" to PitArea(
        setOf("io.github.ppzxc.smq.DefaultQueue", "io.github.ppzxc.smq.PullWaiter"),
        setOf(
            "io.github.ppzxc.smq.DefaultQueueTest",
            "io.github.ppzxc.smq.PullWaiterTest",
            "io.github.ppzxc.smq.InMemorySmq*Test",
        ),
        90,
    ),
    "listener" to PitArea(
        setOf("io.github.ppzxc.smq.QueueListener"),
        setOf("io.github.ppzxc.smq.QueueListener*Test"),
        75,
    ),
)
val pitArea = pitAreas.getValue(providers.gradleProperty("pitArea").orElse("memory").get())

val validatePitTargets = tasks.register("validatePitTargets") {
    group = "verification"
    description = "Checks that literal PIT target classes and tests exist."
    val mainRoots = sourceSets["main"].allJava.srcDirs
    val testRoots = sourceSets["test"].allJava.srcDirs
    inputs.files(mainRoots, testRoots)
    doLast {
        fun classNames(roots: Set<File>) =
            roots.flatMap { root ->
                root.walkTopDown()
                    .filter { it.isFile && it.extension == "java" && it.name != "package-info.java" }
                    .map { it.relativeTo(root).path.removeSuffix(".java").replace(File.separatorChar, '.') }
                    .toList()
            }.toSet()
        val known = classNames(mainRoots) + classNames(testRoots)
        val missing = pitAreas.values
            .flatMap { it.classes + it.tests }
            .filterNot { it.contains('*') || it in known }
            .toSortedSet()
        if (missing.isNotEmpty()) {
            throw GradleException("PIT targets without a source file: ${missing.joinToString()}")
        }
    }
}

tasks.named("check") {
    dependsOn(validatePitTargets)
}

tasks.named("pitest") {
    dependsOn(validatePitTargets)
}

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
