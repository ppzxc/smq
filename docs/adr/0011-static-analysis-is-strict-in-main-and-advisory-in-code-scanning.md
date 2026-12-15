---
status: accepted
date: 2026-12-02
decision-makers: ppzxc
---

# main 정적 분석은 Error Prone과 NullAway를 빌드 오류로 강제한다

## Context and Problem Statement

smq는 Error Prone, NullAway, JSpecify, Spotless, CodeQL을 쓴다. 공개 API는 기본 non-null이고 실제 null 위치에만 `@Nullable`을 붙인다. main의 결함과 null 계약 위반을 컴파일에서 막되 테스트 비용을 제한하려 했고, 테스트 NullAway 제외와 CodeQL 비차단도 당시 결정이다. JSpecify는 컴파일 전용으로 노출한다.

## Considered Options

* main에 Error Prone·NullAway error, JSpecify는 컴파일 전용
* test와 benchmark에도 NullAway 강제
* JSpecify 런타임 공개
* CodeQL 필수 릴리스 게이트
* Error Prone 전역·패키지 억제

## Decision Outcome

We chose option "main에 Error Prone·NullAway error, JSpecify는 컴파일 전용", because 런타임 의존성과 테스트 비용을 늘리지 않고 컴파일에서 결함을 막기 위해서다. `@Nullable`은 JSpecify가 정한 타입 사용 위치에만 붙이고 억제는 가장 좁은 요소에 뒀다. Spotless도 각 커밋이 `check`를 통과하게 했다.

### Consequences

* Good, because main의 경고와 null 계약 위반이 빌드를 실패시키고, 소비자 컴파일 테스트가 JSpecify 노출을 검증한다.
* Bad, because 좁은 억제마다 근거를 남겨야 했고, 도입 당시 테스트 null 위반과 CodeQL 알림은 빌드를 막지 않았다. CodeQL 실행 자체의 실패는 워크플로 실패로 표시한다.

### Confirmation

`config/errorprone/checks.cfg`, `config/nullaway/options.cfg`, `smq.compiler-checks.gradle.kts`와 `.github/workflows/ci-linux.yml`의 `./gradlew check`가 강제한다. `ModuleDescriptorTest`가 JSpecify 정적 전이를, `ConsumerCompilationTest`가 클래스패스·모듈패스 소비자 컴파일을, `NullnessPolicyTest`가 main 패키지의 `@NullMarked`와 JSpecify 전용 nullness 어노테이션을 확인한다. `.github/workflows/scan-codeql.yml`이 PR·main·주간 분석을 확인한다.

## More Information

ADR-0020이 Error Prone 억제의 인접 주석·허용 목록 관리를 검증되는 레지스트리로 대체했고, ADR-0021이 테스트 소스 NullAway 제외와 CodeQL 비차단 운영을 대체했다.