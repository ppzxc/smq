---
status: accepted
date: 2026-12-15
decision-makers: ppzxc
---

# 공개 API 호환성은 Japicmp로 검사하고 승인된 깨뜨림만 허용한다

## Context and Problem Statement

smq 0.0.1을 Maven Central에 발행했다. 다음 릴리스부터는 공개 API의 소스·바이너리 비호환을 사람이 놓치지 않고 확인해야 한다. 공개 표면은 모듈이 export하는 `io.github.ppzxc.smq` 패키지다. 0.1.0 릴리스처럼 공개 API를 의도적으로 깨뜨리는 변경은 PR에서 검사를 통과해야 릴리스할 수 있고, 릴리스하려면 `main`에 merge해야 하는 순환이 생긴다.

## Considered Options

* 릴리스 때 수동 검토
* Japicmp 비교만 사용하고 비호환 변경은 허용하지 않음
* Japicmp 비교에 승인된 깨뜨림 예외를 더함

## Decision Outcome

We chose option "Japicmp 비교에 승인된 깨뜨림 예외를 더함", because 반복 가능한 게이트로 비호환을 막으면서도 승인이 기록된 릴리스 준비 PR만 검사를 건너뛰게 하기 위해서다. 비교 기준은 둘이다. Linux CI는 변경 직전의 `main`과 비교하고, 릴리스 워크플로는 직전 GitHub Release와 비교한다. 첫 릴리스 기준선은 0.0.1이다. Linux CI가 직전 릴리스와 비교하면, 승인된 깨뜨림이 한 번 `main`에 들어간 뒤 다음 릴리스까지 무관한 PR도 모두 라벨이 필요하다. 그러면 그 PR이 새로 깨뜨린 API도 검사를 건너뛴다.

`apiCompatibility`는 공개 타입의 소스·바이너리 비호환을 실패시킨다. `check`의 `verifyPublishedJarBoundary`는 검사 패키지가 배포 JAR의 export와 같은지 확인하고, JSpecify 같은 선택적 컴파일 API의 누락 클래스는 무시한다.

깨뜨리는 변경은 PR에 `api-break-approved` 라벨이 있을 때만 해당 PR의 `apiCompatibility`를 건너뛴다. `check`는 라벨과 관계없이 항상 실행한다. Linux CI는 PR의 `labeled`와 `unlabeled` 활동에도 다시 실행되므로 라벨을 붙이면 승인된 판정으로, 라벨을 빼면 호환성 검사를 포함한 판정으로 PR 상태가 갱신된다. `main` push CI와 릴리스 워크플로에서는 해당 커밋에 연결된 PR 중 같은 라벨을 가진 PR이 있을 때만 건너뛴다. 연결된 PR이 없거나 GitHub API 조회가 실패하거나 라벨이 없으면 `apiCompatibility`를 실행한다. 공개 API를 깨뜨리는 버전을 내는 릴리스 PR도 `api-break-approved` 라벨을 가져야 한다. 릴리스 워크플로는 업로드 직전에 승인을 다시 확인하고, 공개 안내에 릴리스 커밋, 실행 식별자, 업로드 근거가 호환성 검사 통과인지 라벨 승인인지 적는다. 같은 값을 후보 POM의 `smq.release.commit`·`smq.release.run`·`smq.release.approval`과 JAR manifest의 `Smq-Release-*` 속성에 기록해 공개 담당자가 후보와 안내가 같은 실행에서 나온 것인지 대조하게 한다. 이 값은 업로드 잡에서 한 번 계산해 잡 출력으로 안내 잡에 전달하므로, 안내 잡만 재실행해도 업로드 때 기록한 값과 일치한다. 라벨 승인으로 업로드한 경우 철회 시 Portal 배포를 삭제하라는 절차를 적는다. 승인 증거는 라벨을 붙인 PR 리뷰와 merge 기록이다.

0.0.1 호환을 위해 `Smq.snapshot(Path)`는 기본 메서드로, `SqliteBuilder.lockWaitFloor(Duration)`는 공개 메서드로 유지한다.

### Consequences

* Good, because 공개 API 파괴가 CI와 릴리스에서 자동으로 걸리고, 승인이 필요한 경우에만 명시적으로 통과한다.
* Good, because 라벨은 공개 API를 실제로 깨뜨리는 PR과 그 버전을 내는 릴리스 PR에만 필요하다.
* Bad, because Linux CI가 비교할 `main`의 JAR을 한 번 더 빌드한다. 릴리스 기준 JAR은 Maven Central에서 내려받으므로 네트워크가 필요하고 Japicmp는 동작 변경을 검출하지 않는다. 라벨 조회에는 `pull-requests: read` 권한이 필요하며, 라벨이 붙은 PR이 merge된 뒤에야 `main`과 릴리스 검사가 통과한다. 승인을 철회해도 이미 후보로 올라간 Portal 배포는 자동으로 삭제되지 않으므로 공개 전에 라벨을 다시 확인하고 필요하면 배포를 삭제해야 한다. 호환 가능한 추가는 차단하지 않는다.

### Confirmation

`build-logic/src/main/kotlin/smq.api-compatibility.gradle.kts`가 두 작업을 정의한다. `.github/scripts/api-break-approved.sh`가 PR 라벨 또는 커밋에 연결된 PR 라벨을 조회한다. `ci-linux.yml`은 `check`를 항상 돌리고 라벨이 없을 때만 `apiCompatibility`를 더한다. `release-maven-central.yml`은 업로드 전에 `apiCompatibility`를 실행하되 같은 라벨이 확인되면 건너뛴다. `.github/scripts/api-baseline-jar.sh`가 Linux CI의 기준인 `HEAD`의 첫 부모 JAR을 빌드하고, `.github/scripts/api-baseline-version.sh`가 릴리스 워크플로의 기준인 직전 릴리스 버전을 읽는다. `ModuleDescriptorTest`가 단일 공개 패키지 export를 확인한다. 동작 호환성은 검사 범위가 아니다.
