---
status: accepted
date: 2026-12-14
decision-makers: ppzxc
---

# 테스트 소스와 CodeQL도 필수 게이트로 검사한다

## Context and Problem Statement

ADR-0011은 테스트를 NullAway에서 빼고 CodeQL을 비차단으로 뒀다. 테스트는 main과 같은 패키지라 `@NullMarked`가 적용되는데 검사만 빠져 있었고, #292에서 비용과 지적을 다시 측정했다.

## Considered Options

* 기존 제외·비차단 유지
* 테스트·보안 게이트 강화

## Decision Outcome

We chose option "테스트·보안 게이트 강화", because 테스트도 main과 같은 null·버그 검사를 받고 보안·품질 결과를 병합 조건으로 삼기 위해서다.

NullAway를 테스트에도 error로 강제하고 `HandleTestAssertionLibraries`를 켠다. 명시적 null 표시는 main에만 요구하고 의도적 null은 `@NullMarked`가 없는 테스트 전용 `nullboundary`의 `Nulls`로 격리한다. SpotBugs는 `spotbugsTest`로 돌리고 `exclude-test.xml`은 레지스트리의 `sourceSet`별 항목과 대조한다. PMD는 포괄 예외·복잡도 억제를 걷어내고 `CloseResource`만 당시 남겼다.

CodeQL은 `codeql` 잡으로 바꾸고 병합 뒤 `Protect main` 필수 체크로 등록한다. Qodana PR은 지적이 있으면 실패하고 야간 전체 스캔은 유지한다. Trivy는 `--ignore-unfixed` 없이 HIGH/CRITICAL을 막고 예외는 만료일·사유·승인자가 있는 `.trivyignore.yaml`로 둔다. Qodana가 제외하는 테스트는 Gradle 검사가 맡는다.

### Consequences

* Good, because 테스트의 null·버그·포괄 예외가 빌드에서 드러나고 CodeQL·Qodana·의존성 스캔이 병합을 막는다.
* Bad, because `nullboundary` 내부와 `CloseResource` 신규 위반은 검사 밖에 남는다. CodeQL·Qodana 장애나 수정판 없는 새 취약점이 PR을 막는다.

### Confirmation

`smq.compiler-checks.gradle.kts`와 `smq.spotbugs.gradle.kts`가 테스트 NullAway·`spotbugsTest`를 `check`에 적용한다. `NullnessPolicyTest`가 main 패키지의 `@NullMarked`와 `nullboundary` 격리를 확인한다. `scan-codeql.yml`·`scan-qodana-pr.yml`·`scan-dependencies.yml`이 각 게이트를 실행하고 `PolicyExceptionsTest`가 테스트 SpotBugs 필터 대조를 검증한다. `Protect main` 필수 체크 등록은 저장소 설정이라 파일만으로 확인되지 않는다.

## More Information

이 결정은 ADR-0011의 테스트 NullAway 제외와 CodeQL 비차단 부분을 대체한다. #330에서 포괄 `throws`와 포괄 catch를 줄이고 관련 필터·범위 예외를 제거했다.
