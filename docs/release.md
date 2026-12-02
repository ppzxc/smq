# 릴리스 런북

`io.github.ppzxc:smq`를 Maven Central에 공개하는 절차다. 사람이 이 문서를 따라 한다. 예시는 `0.0.1`이다. 다음 버전을 낼 때는 버전 번호만 바꾼다.

공개 워크플로(`.github/workflows/release.yml`)는 업로드까지만 하고, **Publish는 사람이 Portal에서 직접 누른다.** Publish는 되돌릴 수 없다.

## 한눈에 보기

1. 릴리스 PR을 만든다(버전, CHANGELOG, README 상태 문구).
2. PR을 main에 병합하고, 병합 커밋의 CI가 녹색이 될 때까지 기다린다.
3. 공개 워크플로(`Release`)를 실행한다. CI 조회, 기존 배포 확인, 업로드까지 돈다.
4. Portal에서 VALIDATED를 확인하고 **Publish**를 누른다.
5. 릴리스 커밋에 태그와 GitHub Release를 만든다.
6. `0.0.2-SNAPSHOT`으로 올리는 PR을 낸다.

## 릴리스 게이트

공개 워크플로를 실행하기 전에 아래를 모두 통과해야 한다.

| 항목 | 강제 방식 |
|---|---|
| Linux·Windows `check` | CI. 공개 워크플로가 조회 |

조회하는 CI는 릴리스 커밋(main에서 실행한 SHA)의 main push 실행이다. 두 개의 필수 체크 `linux-build`, `windows-build`가 모두 `success`여야 한다.

## 1. 릴리스 PR

릴리스 PR 하나에서 아래를 한꺼번에 바꾼다.

| 파일 | 바꾸는 곳 | 바꾸기 전 | 바꾼 뒤 |
|---|---|---|---|
| `build.gradle.kts` | `version` | `0.0.1-SNAPSHOT` | `0.0.1` |
| `CHANGELOG.md` | `[Unreleased]` 절 이름과 맨 아래 링크 | `## [Unreleased]` | `## [0.0.1] - YYYY-MM-DD`. 위에 빈 `## [Unreleased]` 절을 새로 둔다. 맨 아래 링크는 `[Unreleased]: .../compare/0.0.1...HEAD`, `[0.0.1]: .../releases/tag/0.0.1`로 바꾼다 |
| `README.md` | 맨 위 `> **상태**` 문구 | "곧 Maven Central에 `0.0.1`로 공개할 예정이다. 0.x 동안은 API 호환을 약속하지 않는다." | "Maven Central에 `0.0.1` 공개. 0.x 동안은 API 호환을 약속하지 않는다." |
| `README.md` | 빠른 시작의 "아직 공개 전이라면 ..." 문장 | 있음 | 지운다 |

공개 워크플로는 입력 버전이 `build.gradle.kts`의 `version`과 다르면 실패한다. 버전은 빌드 인자로 주입하지 않고 빌드 스크립트에 하드코딩한다.

### PR 본문 체크리스트

```markdown
- [ ] `build.gradle.kts` version 0.0.1
- [ ] `CHANGELOG.md` `[0.0.1]` 절, 새 `[Unreleased]` 절
- [ ] `README.md` 상태 문구
```

## 2. 병합과 CI 확인

PR을 main에 병합한다. 병합 커밋이 **릴리스 커밋**이다. 그 커밋의 `Linux`와 `Windows` 워크플로(main push)가 끝나 녹색인지 기다린다. 공개 워크플로가 이 결과를 조회하므로 끝나기 전에 실행하면 실패한다.

## 3. 공개 워크플로 실행

GitHub Actions에서 `Release` 워크플로를 main에서 실행하고 `version`에 `0.0.1`을 넣는다. Environment `release`를 쓰고, main에서만 돈다(deployment branch 규칙).

```bash
gh workflow run release.yml --ref main -f version=0.0.1
```

단계는 다음과 같다.

1. `ci-status`: 릴리스 커밋의 CI 상태를 조회한다. 녹색이 아니면 실패한다.
2. `upload`: 입력 버전과 빌드 버전을 맞춰 보고, 같은 버전의 기존 배포를 확인한 뒤, `publishToMavenCentral`로 USER_MANAGED 업로드를 한다.
3. `announce`: Publish를 안내하는 요약을 남기고 끝난다.

### 기존 배포 조회의 한계

Portal API에는 이름과 버전으로 배포를 찾는 목록 조회가 없다. 그래서 워크플로는 배포 상태 대신 POM 파일이 보이는지로 판단한다.

- Maven Central에 `smq-<버전>.pom`이 있으면 이미 PUBLISHED로 보고 실패한다. 버전을 다음 패치로 올린다.
- Portal 다운로드 경로(Bearer 인증)에 `smq-<버전>.pom`이 있으면 VALIDATED 배포가 남아 있다고 보고 실패한다. Portal에서 그 배포를 drop한 뒤 다시 실행한다.
- 그 외에는 기존 배포가 없다고 본다. 검증이 실패한 배포(FAILED)나 아직 검증 중인 배포는 POM이 보이지 않아 이 조회에 걸리지 않는다. Portal 배포 목록을 직접 확인한다.

## 4. Portal Publish

`announce` 요약의 안내대로 한다.

1. <https://central.sonatype.com/publishing/deployments>에서 smq `0.0.1` 배포가 VALIDATED가 될 때까지 기다린 뒤 연다. FAILED이면 Publish하지 않는다.
2. **Publish**를 누른다. 되돌릴 수 없다.

Central에 반영되기까지 시간이 걸린다.

## 5. 태그와 GitHub Release

태그는 `v` 없이 버전 그대로(`0.0.1`) 쓴다. Publish한 뒤 **릴리스 커밋**에 건다. `--target`에는 2단계의 병합 커밋 SHA를 준다. 이 시점의 main HEAD가 아닐 수 있으니 SHA를 직접 적는다.

```bash
# CHANGELOG.md의 [0.0.1] 절만 잘라 노트 파일로 만든다
awk '/^## \[0\.0\.1\]/{f=1;next} /^## \[/{f=0} f' CHANGELOG.md > /tmp/notes-0.0.1.md
gh release create 0.0.1 --target <릴리스 커밋 SHA> --title 0.0.1 --notes-file /tmp/notes-0.0.1.md
```

## 6. 다음 SNAPSHOT으로 올리기

공개 후 `build.gradle.kts`의 `version`을 `0.0.2-SNAPSHOT`으로 올리는 PR을 낸다. main은 항상 "다음 패치-SNAPSHOT"이다. 이 PR은 5단계 뒤에 병합해도 되지만, 공개 워크플로를 다시 돌릴 일이 있으면 그 전에는 병합하지 않는다(버전 확인 단계가 실패한다). 0.0.x 동안은 무엇을 바꾸든 패치 번호만 올리고, 정해진 릴리스 주기는 없다. 다만 호환을 깨는 변경은 마이너를 올린다. 한 JVM 전용으로 범위를 좁힌 변경([ADR 0012](adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md))이 `0.1.0`이고, 릴리스 노트에 둘째 프로세스의 `open`이 `StorageLockedException`으로 실패한다는 호환 파괴를 적는다.

## 7. Deployment 기록 정리

`environment: release`를 쓰는 잡(`upload`)이 돌 때마다 저장소 메인 페이지의 Deployments에 기록이 쌓인다. 재시도하면 더 늘어난다. 시크릿 격리에 필요한 구조라 워크플로는 바꾸지 않고, 릴리스를 끝낸 뒤 정리한다. 삭제는 되돌릴 수 없고, 실행 이력은 Actions 탭에 남는다.

```bash
for id in $(gh api repos/ppzxc/smq/deployments --jq '.[].id'); do
  gh api -X POST repos/ppzxc/smq/deployments/$id/statuses -f state=inactive >/dev/null
  gh api -X DELETE repos/ppzxc/smq/deployments/$id
done
```

## 문제가 생겼을 때

### 스테이징 실패: drop하고 다시 올린다

Portal 검증이 FAILED이면 Publish하지 않는다. Portal 배포 목록에서 그 배포를 drop하고, 원인을 고친 뒤 공개 워크플로를 다시 실행한다. 소스를 고쳤다면 릴리스 PR을 새로 내서 릴리스 커밋부터 다시 정한다. drop하지 않고 다시 실행하면 기존 배포 조회 단계가 실패한다.

### 공개 후 문제: 되돌리지 않는다

Central에 PUBLISHED된 버전은 지우거나 덮어쓰지 않는다. 문제는 GitHub 이슈로 적고 다음 패치(`0.0.2`)에서 고친다.

### 로컬 예비 경로

CI의 업로드가 막히면 로컬에서 직접 올릴 수 있다. WSL의 `~/.gradle/gradle.properties`에 `mavenCentralUsername`, `mavenCentralPassword`, `signing.keyId`, `signing.password`, `signing.secretKeyRingFile`(`~/.gnupg/secring-smq.gpg`)이 있어야 한다. 릴리스 커밋을 체크아웃한 상태에서 한다.

```bash
./gradlew publishToMavenCentral
```

이것도 USER_MANAGED라서 Portal에서 Publish를 눌러야 공개된다. 업로드 후에는 4~6단계를 이어서 한다. 서명 키는 RSA 4096 `710BF4DF`이고 keyserver.ubuntu.com에 공개되어 있다.

### 토큰이나 키가 유출됐을 때

Portal 사용자 토큰이 유출되면 Portal(<https://central.sonatype.com/account>)에서 토큰을 폐기하고 다시 발급한다. 그리고 아래 두 곳을 새 값으로 바꾼다.

- GitHub Environment `release`의 시크릿 `ORG_GRADLE_PROJECT_MAVENCENTRALUSERNAME`, `ORG_GRADLE_PROJECT_MAVENCENTRALPASSWORD`
- 로컬 `~/.gradle/gradle.properties`

Portal 토큰은 만료가 없어서 폐기하지 않으면 계속 유효하다. 서명 키가 유출되면 키를 폐기(revocation)하고 새 키를 만들어 keyserver에 올린 뒤 시크릿 `ORG_GRADLE_PROJECT_SIGNINGINMEMORYKEY`, `ORG_GRADLE_PROJECT_SIGNINGINMEMORYKEYPASSWORD`를 바꾼다. 이미 공개된 버전의 서명은 바꿀 수 없다.

## 참고

- 워크플로: `.github/workflows/release.yml`(Release), `linux.yml`, `windows.yml`
