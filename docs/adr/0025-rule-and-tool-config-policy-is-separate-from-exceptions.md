---
status: accepted
date: 2026-12-16
decision-makers: ppzxc
---

# 규칙·도구 설정 정책은 승인 예외와 구분한다

## Context and Problem Statement

#401에서 PMD·Qodana 설정 억제도 `config/policy/policy-exceptions.xml`의 `<config>` 항목으로 등록하면서 규칙·도구 설정 정책 7건이 승인·재검토 대상이 됐다. 이 중 일부는 코드 위반을 숨기는 예외가 아니라 프로젝트 정책에 따른 룰셋 구성·진단 제외이고, 일부는 구조적으로 없앨 수 있는 억제다. 개별 코드 예외와 설정 정책을 같은 방식으로 승인하면 예외의 승인·재검토 기록이 흐려진다.

## Considered Options

* `<config>` 승인 예외 하나로 유지
* 7건을 모두 제거해 `<config>` 항목을 0건으로 만든다
* 규칙·도구 설정 정책과 승인 예외를 분리한다

## Decision Outcome

We chose option "규칙·도구 설정 정책과 승인 예외를 분리한다", because 코드 위반 억제에는 개별 승인·재검토가 필요하지만 프로젝트 정책을 반영한 룰셋 구성과 진단 제외는 PR 리뷰로 승인되며 만료 날짜를 반복할 근거가 없기 때문이다.

`config/policy/policy-exceptions.xml`의 `<config>`는 승인·재검토가 필요한 예외로 유지하고, `<policy path="..." rule="...">사유</policy>`는 규칙·도구 설정 정책으로 선언한다. `<policy>`는 `approvedBy`/`reviewBy`를 받지 않고 파서가 허용하지 않는 속성을 거부한다. 다만 승인 면제 범위는 검증기의 명시적 허용 목록에 있는 `all.xml` 진단 제외 네 건과 Qodana 생성 소스 제외 한 건으로 제한한다. 코드 위반을 숨기는 PMD 억제, Error Prone 비활성화, Trivy 취약점 예외는 허용 목록에 없으므로 `<policy>`가 아니라 승인 기록이 있는 `<config>`로만 등록할 수 있다. `ConfigSuppressionScanner`가 찾은 설정 억제는 `<config>`와 `<policy>` 키의 합집합과 정확히 일치해야 하며, 누락·고아·중복과 `<policy>`의 빈 경로·규칙·사유, 허용 목록 밖 정책은 `verifyPolicyExceptions`가 실패시킨다.

7건의 처리는 다음과 같다.

* PMD SHOULD의 `UnusedAssignment` 전역 `violationSuppressRegex`를 제거했다. PMD의 `UnnecessaryWarningSuppression`은 현재 실행의 활성 규칙 집합에 없는 규칙의 억제도 불필요한 억제로 보고하므로 MUST 룰셋에는 두지 않고, MUST 규칙의 억제도 함께 검증할 수 있도록 SHOULD 룰셋에서 검증 대상 MUST 규칙을 포함한 채 SHOULD 태스크에서 실행한다.
* PMD SHOULD의 `SqliteStorage` 클래스 `CyclomaticComplexity` XPath 예외는 상태 머신의 내부 책임을 `SqliteQueues`, `SqlitePull`, `SqliteSettle`, `SqliteSnapshot`, `MessageHeaders` helper로 나눠 클래스 총 복잡도를 기준 아래로 낮추고 제거했다. 메서드 복잡도 기준과 `classReportLevel`은 유지한다.
* PMD 전체 진단 룰셋의 `CommentDefaultAccessModifier`·`PrematureDeclaration`·`LoosePackageCoupling`·`CommentRequired` 제외는 프로젝트 주석 정책·block-start 선언 규칙과 충돌하거나 프로젝트 패키지 경계가 없으므로 `all.xml` 제외를 유지하고 `<policy>`로 선언한다.
* Qodana의 `build-logic/build/generated-sources` 경로 제외는 Qodana의 Gradle import가 스테이징된 사본에서 included build를 컴파일하며 생성 소스를 다시 만들고 Qodana가 그 생성 소스를 소스 루트로 분석하기 때문에 필요하다. 생성 소스는 수기 작성 코드가 아니므로 `qodana.yaml` 제외를 유지하고 승인 예외가 아닌 `<policy>`로 선언한다. 빌드 디렉터리를 스캔 대상 밖으로 옮기는 방법도 시도했지만 Qodana가 Gradle 모델의 소스 루트를 따라가 생성 소스를 계속 분석했다.

### Consequences

* Good, because 코드 위반 예외의 승인 기록과 프로젝트 정책 선언이 구분되고, 설정 억제가 사라지거나 바뀌면 검증기가 계속 잡는다. SHOULD 중복 규칙과 `SqliteStorage` 복잡도 예외가 사라지고 `SqliteStorage`가 책임별 helper로 나뉜다.
* Bad, because 레지스트리에 두 종류의 항목이 공존하고 검증기가 둘의 합집합을 대조해야 한다. `all.xml`의 진단 제외 네 건과 Qodana 생성 소스 제외는 각 도구의 분석 보고에서 여전히 빠진다.

### Confirmation

`PolicyExceptionsTest`가 `<policy>` 파싱, 승인 속성 거부, 허용 목록 밖 정책 거부, `<config>`·`<policy>` 합집합 대조, 누락·고아·중복 검출과 SHOULD 태스크의 MUST 규칙 억제 검증을 확인한다. `verifyPolicyExceptions`가 실제 레지스트리와 설정을 대조하고, `pmdMainShould`·`pmdMainAll`·`qodanaScan`과 SQLite 계약 테스트가 분할 뒤 검사 범위와 저장소 동작을 확인한다.

## More Information

이 결정은 ADR-0020의 `config` 항목을 승인 예외와 동일하게 취급한 부분을 대체한다. 레지스트리 한 곳에서 승인 기록을 검증한다는 결정 자체는 유지한다. 허용 목록 범위와 MUST·SHOULD 룰셋 구성은 ADR-0026이 대체했다.
