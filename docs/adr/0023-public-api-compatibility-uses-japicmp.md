---
status: accepted
date: 2026-12-07
decision-makers: ppzxc
---

# 공개 API 호환성은 Japicmp로 검사한다

## Context and Problem Statement

smq 0.0.1을 Maven Central에 발행했다. 다음 릴리스부터는 공개 API의 소스·바이너리 비호환을 사람이 놓치지 않고 확인해야 한다. 공개 표면은 모듈이 export하는 `io.github.ppzxc.smq` 패키지다.

## Considered Options

* 릴리스 때 수동 검토
* Japicmp 비교

## Decision Outcome

We chose option "Japicmp 비교", because 반복 가능한 게이트로 비호환을 막고 호환 가능한 추가는 자동으로 통과시키기 위해서다. 첫 기준선은 0.0.1이고 Linux CI와 릴리스 워크플로는 직전 GitHub Release 태그를 기준으로 읽는다.

`apiCompatibility`는 공개 타입의 소스·바이너리 비호환을 실패시킨다. `check`의 `verifyPublishedJarBoundary`는 검사 패키지가 배포 JAR의 export와 같은지 확인하고, JSpecify 같은 선택적 컴파일 API의 누락 클래스는 무시한다. 비호환 예외는 정책 레지스트리에 두지 않고 호환 API 추가나 다음 메이저 릴리스로 미룬다. 0.0.1 호환을 위해 `Smq.snapshot(Path)`는 기본 메서드로, `SqliteBuilder.lockWaitFloor(Duration)`는 공개 메서드로 유지한다.

### Consequences

* Good, because 공개 API 파괴가 CI와 릴리스에서 자동으로 걸린다.
* Bad, because 기준 JAR을 Maven Central에서 내려받으므로 네트워크가 필요하고 Japicmp는 동작 변경을 검출하지 않는다. 호환 가능한 추가는 차단하지 않는다.

### Confirmation

`build-logic/src/main/kotlin/smq.api-compatibility.gradle.kts`가 두 작업을 정의한다. `ci-linux.yml`은 `check apiCompatibility`를, `release-maven-central.yml`은 `apiCompatibility`를 실행하고 `.github/scripts/api-baseline-version.sh`가 직전 릴리스 버전을 읽는다. `ModuleDescriptorTest`가 단일 공개 패키지 export를 확인한다. 동작 호환성은 검사 범위가 아니다.