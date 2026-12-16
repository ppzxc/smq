---
status: accepted
date: 2026-12-03
decision-makers: ppzxc
---

# 검사 억제의 승인 기록은 검증되는 레지스트리 한 곳에 둔다

## Context and Problem Statement

검사 억제는 `@SuppressWarnings`와 export된 `@PolicyException`의 짝으로 기록했다. 대부분 테스트에 있었고 `approvedBy`·`reviewBy`가 거의 같아 항목별 정보를 담지 못했다. Error Prone 억제는 인접 주석과 허용 목록으로 따로 관리했다(ADR-0011).

## Considered Options

* 어노테이션·주석 유지
* 검증되는 레지스트리

## Decision Outcome

We chose option "검증되는 레지스트리", because 승인·재검토 정보가 실제 값을 갖게 하고 누락·고아·만료를 빌드가 잡게 하기 위해서다. `@PolicyException`은 삭제하고 코드에는 도구가 읽는 억제만 남긴다.

`config/policy/policy-exceptions.xml`의 `entry`는 경로·멤버·규칙을 키로 사유·승인자·재검토일을 기록하고 반복 테스트 패턴은 소스 세트 `scoped`로 둔다. 어노테이션을 붙일 수 없는 PMD·Qodana·컴파일러·Trivy 설정 억제는 `path`·`rule`·`approvedBy`·`reviewBy`와 본문 사유를 가진 `config` 항목으로 등록한다. `config` 항목의 `rule`에는 PMD 조건과 Trivy 적용 범위의 SHA-256이 포함되어 조건이 바뀌면 새 승인이 필요하다. `verifyPolicyExceptions`는 javac Tree API로 `@SuppressWarnings`를, Kotlin 파서로 `build-logic/src`의 `@Suppress`를, 설정 스캐너로 PMD·Qodana·컴파일러·Trivy 억제를 읽어 누락·고아·중복·만료·형식 오류·포괄 억제를 실패시키고 `check`에 연결한다. Error Prone·javac 억제와 SpotBugs `<Match>`도 같은 레지스트리로 대조하며, 승인 증거는 항목을 추가한 PR의 승인이다.

### Consequences

* Good, because 승인 기록이 한 곳에 모이고 고아 억제와 만료 항목이 빌드에서 드러난다.
* Bad, because 경로·멤버·매개변수 타입 변경이 레지스트리 갱신을 강제하고 `scoped`는 새 위반을 막지 못한다. 설정 억제도 같은 재검토일을 쓰므로 설정을 바꿀 때 항목을 함께 갱신해야 한다. `@PolicyException` 삭제는 외부 컴파일을 깰 수 있는 공개 API 변경이며, 패키지만 다른 동명 타입은 구분하지 못한다.

### Confirmation

`smq.policy-exceptions.gradle.kts`의 `verifyPolicyExceptions`가 `check`에 연결돼 있고 build-logic의 `PolicyExceptionsTest`가 스캐너·검증기·SpotBugs 대조를 시험한다. `ConfigSuppressionScanner`가 PMD `violationSuppress*`·규칙 제외, Qodana 경로 제외, 컴파일러 `OFF`/`WARN`, Trivy 예외를 레지스트리와 대조한다. 빌드 로직으로 검사 자체를 끄는 변경은 여전히 PR 리뷰로 막는다.

## More Information

이 결정은 ADR-0011의 "인접 주석으로 설명" 규정을 대체한다. 설정 수준 규칙·도구 정책을 승인 예외와 구분하는 결정은 ADR-0025가 이 문서의 `config` 항목 취급을 대체한다.
