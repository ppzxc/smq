# 릴리스 런북

`io.github.ppzxc:smq`를 Maven Central에 공개하는 절차다. 사람이 이 문서를 따라 한다. 예시는 `0.0.1`이다. 다음 버전을 낼 때는 버전 번호만 바꾼다.

공개 워크플로(`.github/workflows/release.yml`)는 업로드와 스테이징 검증까지만 하고, **Publish는 사람이 Portal에서 직접 누른다.** Publish는 되돌릴 수 없다.

## 한눈에 보기

1. 릴리스 PR을 만든다(버전, CHANGELOG, README 상태 문구). PR head에서 수동 게이트를 돌려 결과를 PR 본문에 붙인다.
2. PR을 main에 병합하고, 병합 커밋의 CI가 녹색이 될 때까지 기다린다.
3. 공개 워크플로(`Release`)를 실행한다. CI 조회, 기존 배포 확인, 업로드, VALIDATED 대기, 배포 테스트 (b)까지 돈다.
4. Portal에서 **Publish**를 누른다.
5. 배포 테스트 워크플로를 `repository=central`로 실행해 (c)를 확인한다.
6. 릴리스 커밋에 태그와 GitHub Release를 만든다.
7. `0.0.2-SNAPSHOT`으로 올리는 PR을 낸다.

## 릴리스 게이트

공개 워크플로를 실행하기 전에 아래를 모두 통과해야 한다.

| 항목 | 강제 방식 |
|---|---|
| Linux·Windows `check` | CI. 공개 워크플로가 조회 |
| 배포 테스트 (a), Linux·Windows | CI. 공개 워크플로가 조회 |
| 공개 API 스모크와 JVM 복구 스모크 | Linux CI에서 실행하고 결과 artifact 보관 |
| 지정 장비 성능 보고서 | `benchmark-results/release-report.json`의 환경·revision·완전성을 `benchmark-gate`가 확인. 임시 성능 기준은 정보용이며 차단하지 않음 |
| 배포 테스트 (b) | 공개 워크플로 안. 실패하면 Publish하지 않는다 |

조회하는 CI는 릴리스 커밋(main에서 실행한 SHA)의 main push 실행이다. 네 개의 필수 체크 `linux-build`, `windows-build`, `linux-deploy-test`, `windows-deploy-test`가 모두 `success`여야 한다. Linux 잡은 공개 API 스모크와 JVM 복구를 실행하고 결과를 artifact로 보관한다. 배포 테스트 (a), (b), (c)는 같은 하네스(`deploy-test/run-all.sh`)를 쓰고 저장소 URL만 다르다. (a)는 `publishToMavenLocal`, (b)는 Portal 스테이징, (c)는 공개 후 Central이다.

## 1. 릴리스 PR

릴리스 PR 하나에서 아래를 한꺼번에 바꾼다.

### 바꿀 지점

| 파일 | 바꾸는 곳 | 바꾸기 전 | 바꾼 뒤 |
|---|---|---|---|
| `build.gradle.kts` | `version` | `0.0.1-SNAPSHOT` | `0.0.1` |
| `CHANGELOG.md` | `[Unreleased]` 절 이름과 맨 아래 링크 | `## [Unreleased]` | `## [0.0.1] - YYYY-MM-DD`. 위에 빈 `## [Unreleased]` 절을 새로 둔다. 맨 아래 링크는 `[Unreleased]: .../compare/0.0.1...HEAD`, `[0.0.1]: .../releases/tag/0.0.1`로 바꾼다 |
| `README.md` | 맨 위 `> **상태**` 문구 | "곧 Maven Central에 `0.0.1`로 공개할 예정이다. 0.x 동안은 API 호환을 약속하지 않는다." | "Maven Central에 `0.0.1` 공개. 0.x 동안은 API 호환을 약속하지 않는다." |
| `README.md` | 빠른 시작의 "아직 공개 전이라면 ..." 문장 | 있음 | 지운다 |

공개 워크플로는 입력 버전이 `build.gradle.kts`의 `version`과 다르면 실패한다. 버전은 빌드 인자로 주입하지 않고 빌드 스크립트에 하드코딩한다.

### 수동 게이트 실행

깨끗한 candidate checkout에서 `ns0270.nanoit.kr`의 XFS에 paired release gate를 실행한다. 기준 revision은 마지막 승인 릴리스여야 한다. 그 릴리스가 실행되지 않으면 required CI가 녹색인 가장 최근 main SHA를 `green-main` fallback으로 기록한다.

Fallback을 쓸 때는 GitHub에서 모든 required CI가 녹색인 가장 최근 main SHA를 확인하고, 현재 깨끗한 후보 checkout에서 그 SHA를 reference로 측정한다. Seed run의 candidate 쪽 결과는 버리고 `reference/backlog-report.json`에서 임시 기준을 만든다. `--allow-external-revision`은 지정 호스트와 XFS 확인은 유지하면서 report revision이 현재 후보 HEAD와 같아야 한다는 조건만 해제한다. 기준선을 파일에 반영해 커밋하면 후보 SHA가 바뀌므로 그 다음 paired release gate를 새로 실행한다.

```bash
SMQ_REFERENCE_KIND=green-main SMQ_REFERENCE_REF="$GREEN_MAIN_SHA" \
  ./smoke-harness/run-paired-release-suite.sh "$GREEN_MAIN_SHA" "$(git rev-parse HEAD)" screen build/green-main-seed
python3 smoke-harness/release_gate.py baseline \
  --report build/green-main-seed/reference/backlog-report.json \
  --output build/green-main-baseline.json \
  --reference-kind green-main --reference-ref "$GREEN_MAIN_SHA" \
  --allow-external-revision
cp build/green-main-baseline.json smoke-harness/release-baseline.json
git add smoke-harness/release-baseline.json
git commit -m "Use green main as provisional release reference"
```

```bash
./smoke-harness/run-release-gate.sh  # 3쌍 선별, 필요한 조건의 새 10쌍 확인, 보고서 작성
```

실행기는 16개 조건(내구성 2 × 큐 종류 4 × 깊이 2)의 reference/candidate 쌍을 세 번 교차 측정한다. Holm 조정 구간이 경계와 겹치는 조건만 같은 revision 쌍으로 새 10회씩 재측정한다. 각 반복은 별도 JVM과 SQLite 파일을 쓴다. 지정 호스트/XFS가 아니거나 보고서가 누락·손상되거나 쌍의 설정이 다르면 측정 유효성 오류다. 통계 분석은 48개 비교 family에 Holm 보정을 적용하고 원시 표본, 조정 구간, 분석 revision과 교차 순서 manifest를 남긴다. 80% 처리량, 70% 정산 깊이, 120% p99는 임시값이라 회귀 결과도 현재 INFO로 보고 릴리스를 차단하지 않는다.

후보 결과와 최종 통계 분석을 `benchmark-results/release-report.json`에 저장한다. paired raw samples와 manifest는 `benchmark-results/paired-release/<revision>/`에 보존한다. 보고서는 측정 revision 기준 14일 이내여야 하고, 측정 뒤 변경은 결과 해석, 하네스, 문서, 워크플로와 증거 파일에 한정한다. Release workflow는 표본과 환경 외에 최종 분석의 reference/candidate revision도 확인한다. 보고서의 측정 revision이 병합 후 main 이력에 남도록 이 변경은 merge commit으로 병합한다. Squash 또는 rebase로 병합한 경우에는 병합된 main revision에서 다시 측정한다.

```bash
revision=$(git rev-parse HEAD)
report_dir="build/release-benchmark/$revision"
evidence_dir="benchmark-results/paired-release/$revision"
mkdir -p "$evidence_dir"
cp "$report_dir/backlog-report.json" benchmark-results/release-report.json
cp -R "$report_dir/paired" "$evidence_dir/screen"
if [ -d "$report_dir/confirmation" ]; then cp -R "$report_dir/confirmation" "$evidence_dir/confirmation"; fi
git add benchmark-results/release-report.json
git add "$evidence_dir"
git commit -m "record designated-host release benchmark"
```

`Release` 워크플로는 파일이 없거나 오래됐거나, 표본·환경·paired 분석 revision·manifest가 유효하지 않으면 `benchmark-gate`에서 실패한다. 임시 성능 한계 미달, `REGRESSION`, `INCONCLUSIVE`는 현재 정보용이고 업로드를 막지 않는다. 대표 워크로드의 절대 목표와 회귀 허용치가 승인된 뒤에만 통계 판정을 차단 기준으로 승격한다.

기존 성능 기준과 무작위 불변식의 대응은 [벤치마크 전환표](benchmark-transition.md)에 기록한다. PR 본문에는 새 기준선 보고서와 지정 장비 릴리스 게이트 결과를 남긴다.

### PR 본문 양식

```markdown
## 릴리스 게이트 결과 (PR head <커밋 SHA>)

- 장비: <호스트, OS, 파일시스템, 컨트롤러 캐시 상태>
- smq paired 통계 비교: INFO (`./smoke-harness/run-release-gate.sh`, `MET`/`REGRESSION`/`INCONCLUSIVE` 요약, 보고서 <경로>)
- 제품 절대 성능 목표: 미정, 보고 전용

## 바꾼 곳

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
2. `upload`: 입력 버전과 빌드 버전을 맞춰 보고, 같은 버전의 기존 배포를 확인한 뒤, `publishToMavenCentral`로 USER_MANAGED 업로드를 하고 VALIDATED를 기다린다(최대 30분).
3. `staging-test`: 배포 테스트 (b). Portal 스테이징에서 소비자 4개(Gradle과 Maven, 클래스패스와 모듈 경로)를 Linux와 Windows에서 돌린다.
4. `announce`: Publish를 안내하는 요약을 남기고 끝난다.

### 기존 배포 조회의 한계

Portal API에는 이름과 버전으로 배포를 찾는 목록 조회가 없다. 그래서 워크플로는 배포 상태 대신 POM 파일이 보이는지로 판단한다.

- Maven Central에 `smq-<버전>.pom`이 있으면 이미 PUBLISHED로 보고 실패한다. 버전을 다음 패치로 올린다.
- Portal 다운로드 경로(Bearer 인증)에 `smq-<버전>.pom`이 있으면 VALIDATED 배포가 남아 있다고 보고 실패한다. Portal에서 그 배포를 drop한 뒤 다시 실행한다.
- 그 외에는 기존 배포가 없다고 본다. 검증이 실패한 배포(FAILED)나 아직 검증 중인 배포는 POM이 보이지 않아 이 조회에 걸리지 않는다. Portal 배포 목록을 직접 확인한다.

### Maven 대비책은 적용하지 않았다

Maven `settings.xml`의 `httpHeaders`로 Bearer 헤더를 붙일 수 있는지가 스펙의 위험이었다. #96에서 가능함을 확인했다. 그래서 (b)에서 Gradle 소비자 2개만 돌리는 대비책은 적용하지 않았고, (b)는 소비자 4개를 모두 돌린다.

## 4. Portal Publish

(b)가 통과하면 `announce` 요약의 안내대로 한다.

1. <https://central.sonatype.com/publishing/deployments>에서 smq `0.0.1` 배포(VALIDATED)를 연다.
2. **Publish**를 누른다. 되돌릴 수 없다.

Central에 반영되기까지 시간이 걸린다.

## 5. 배포 테스트 (c)

Publish한 뒤 `Deploy test` 워크플로를 `repository=central`로 실행한다. 시크릿 없이 Central에서 해석될 때까지 재시도하고, 상한은 약 2시간이다. 해석된 뒤의 소비자 실행은 재시도하지 않는다.

```bash
gh workflow run deploy-test.yml --ref main -f version=0.0.1 -f repository=central
```

## 6. 태그와 GitHub Release

태그는 `v` 없이 버전 그대로(`0.0.1`) 쓴다. Publish하고 (c)를 확인한 뒤 **릴리스 커밋**에 건다. `--target`에는 2단계의 병합 커밋 SHA를 준다. 이 시점의 main HEAD가 아닐 수 있으니 SHA를 직접 적는다.

```bash
# CHANGELOG.md의 [0.0.1] 절만 잘라 노트 파일로 만든다
awk '/^## \[0\.0\.1\]/{f=1;next} /^## \[/{f=0} f' CHANGELOG.md > /tmp/notes-0.0.1.md
gh release create 0.0.1 --target <릴리스 커밋 SHA> --title 0.0.1 --notes-file /tmp/notes-0.0.1.md
```

공개는 됐는데 (c)가 실패해도 태그와 Release는 만들고, 문제는 이슈로 적는다.

## 7. 다음 SNAPSHOT으로 올리기

공개 후 `build.gradle.kts`의 `version`을 `0.0.2-SNAPSHOT`으로 올리는 PR을 낸다. main은 항상 "다음 패치-SNAPSHOT"이다. 이 PR은 6단계 뒤에 병합해도 되지만, 공개 워크플로를 다시 돌릴 일이 있으면 그 전에는 병합하지 않는다(버전 확인 단계가 실패한다). 0.0.x 동안은 무엇을 바꾸든 패치 번호만 올리고, 정해진 릴리스 주기는 없다. 다만 호환을 깨는 변경은 마이너를 올린다. 한 JVM 전용으로 범위를 좁힌 변경([ADR 0012](adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md))이 `0.1.0`이고, 릴리스 노트에 둘째 프로세스의 `open`이 `StorageLockedException`으로 실패한다는 호환 파괴를 적는다.

## 8. Deployment 기록 정리

`environment: release`를 쓰는 잡(`upload` 1개, `staging` matrix 2개)이 돌 때마다 저장소 메인 페이지의 Deployments에 기록이 쌓인다. 재시도하면 더 늘어난다. 시크릿 격리에 필요한 구조라 워크플로는 바꾸지 않고, 릴리스를 끝낸 뒤 정리한다. 삭제는 되돌릴 수 없고, 실행 이력은 Actions 탭에 남는다.

```bash
for id in $(gh api repos/ppzxc/smq/deployments --jq '.[].id'); do
  gh api -X POST repos/ppzxc/smq/deployments/$id/statuses -f state=inactive >/dev/null
  gh api -X DELETE repos/ppzxc/smq/deployments/$id
done
```

## 문제가 생겼을 때

### 스테이징 실패: drop하고 다시 올린다

(b)나 업로드 검증이 실패하면 Publish하지 않는다. Portal 배포 목록에서 그 배포를 drop하고, 원인을 고친 뒤 공개 워크플로를 다시 실행한다. 소스를 고쳤다면 릴리스 PR을 새로 내서 릴리스 커밋부터 다시 정한다. drop하지 않고 다시 실행하면 기존 배포 조회 단계가 실패한다.

### 공개 후 문제: 되돌리지 않는다

Central에 PUBLISHED된 버전은 지우거나 덮어쓰지 않는다. 문제는 GitHub 이슈로 적고 다음 패치(`0.0.2`)에서 고친다.

### 로컬 예비 경로

CI의 업로드가 막히면 로컬에서 직접 올릴 수 있다. WSL의 `~/.gradle/gradle.properties`에 `mavenCentralUsername`, `mavenCentralPassword`, `signing.keyId`, `signing.password`, `signing.secretKeyRingFile`(`~/.gnupg/secring-smq.gpg`)이 있어야 한다. 릴리스 커밋을 체크아웃한 상태에서 한다.

```bash
./gradlew publishToMavenCentral
```

이것도 USER_MANAGED라서 Portal에서 Publish를 눌러야 공개된다. 업로드 후에는 배포 테스트 (b)를 `Deploy test` 워크플로로 직접 실행하고(`repository=staging`), 3~6단계의 나머지를 이어서 한다. 서명 키는 RSA 4096 `710BF4DF`이고 keyserver.ubuntu.com에 공개되어 있다.

### 토큰이나 키가 유출됐을 때

Portal 사용자 토큰이 유출되면 Portal(<https://central.sonatype.com/account>)에서 토큰을 폐기하고 다시 발급한다. 그리고 아래 두 곳을 새 값으로 바꾼다.

- GitHub Environment `release`의 시크릿 `ORG_GRADLE_PROJECT_MAVENCENTRALUSERNAME`, `ORG_GRADLE_PROJECT_MAVENCENTRALPASSWORD`
- 로컬 `~/.gradle/gradle.properties`

Portal 토큰은 만료가 없어서 폐기하지 않으면 계속 유효하다. 서명 키가 유출되면 키를 폐기(revocation)하고 새 키를 만들어 keyserver에 올린 뒤 시크릿 `ORG_GRADLE_PROJECT_SIGNINGINMEMORYKEY`, `ORG_GRADLE_PROJECT_SIGNINGINMEMORYKEYPASSWORD`를 바꾼다. 이미 공개된 버전의 서명은 바꿀 수 없다.

## 참고

- 워크플로: `.github/workflows/release.yml`(Release), `.github/workflows/deploy-test.yml`(Deploy test), `linux.yml`, `windows.yml`
- 배포 테스트 하네스: `deploy-test/run-all.sh`
- 벤치마크 전환표: [docs/benchmark-transition.md](benchmark-transition.md)
- 성능·내구성 하네스: [smoke-harness/README.md](../smoke-harness/README.md)
