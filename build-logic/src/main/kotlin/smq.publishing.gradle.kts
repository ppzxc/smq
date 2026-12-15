import com.vanniktech.maven.publish.JavaLibrary
import com.vanniktech.maven.publish.JavadocJar
import com.vanniktech.maven.publish.SourcesJar
import org.gradle.external.javadoc.StandardJavadocDocletOptions
import org.gradle.plugins.signing.SigningExtension

plugins {
    `java-library`
    id("com.vanniktech.maven.publish")
}

tasks.javadoc {
    (options as StandardJavadocDocletOptions).apply {
        addStringOption("Xdoclint:all,-missing", "-quiet")
        addBooleanOption("Werror", true)
        encoding = "UTF-8"
    }
}

val releaseCommit = providers.gradleProperty("smqReleaseCommit")
val releaseRun = providers.gradleProperty("smqReleaseRun")
val releaseApproval = providers.gradleProperty("smqReleaseApproval")

tasks.jar {
    manifest {
        attributes["Implementation-Version"] = project.version
        releaseCommit.orNull?.let { attributes["Smq-Release-Commit"] = it }
        releaseRun.orNull?.let { attributes["Smq-Release-Run"] = it }
        releaseApproval.orNull?.let { attributes["Smq-Release-Approval"] = it }
    }
}

tasks.check {
    dependsOn(tasks.javadoc)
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
        releaseCommit.orNull?.let { properties.put("smq.release.commit", it) }
        releaseRun.orNull?.let { properties.put("smq.release.run", it) }
        releaseApproval.orNull?.let { properties.put("smq.release.approval", it) }
    }
}
