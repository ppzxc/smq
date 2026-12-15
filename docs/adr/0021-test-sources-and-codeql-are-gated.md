# 테스트 소스에도 NullAway와 SpotBugs를 강제하고 CodeQL을 필수 체크로 둔다

ADR-0011은 테스트를 NullAway 대상에서 제외하고 CodeQL을 비차단으로 두었다. #292에서 테스트 소스 검사 방안을 다시 측정했다. 테스트는 main과 같은 패키지에 있어 main의 `@NullMarked`가 이미 적용된다. NullAway를 끄면 테스트가 규칙을 어기는지 확인하지 못한다.

## 결정

- NullAway를 테스트에도 error로 강제한다. `HandleTestAssertionLibraries`를 켠다. 명시적 null 표시 요구(`requireExplicitNullMarking`)는 main에만 둔다. 의도적으로 `null`을 넘기는 테스트는 `@NullMarked`가 없는 테스트 전용 경계 패키지 `io.github.ppzxc.smq.nullboundary`의 `Nulls.nullOf(Class<T>)`를 사용한다(#334). 기존 `io.github.ppzxc.smq.Nulls#nullValue()`에 있던 `NullAway`·`TypeParameterUnusedInFormals` 억제 2건은 경계 패키지 분리로 대체해 `config/policy/policy-exceptions.xml`에서 제거했다.
- SpotBugs를 `spotbugsTest`로 테스트 클래스에도 돌린다. 필터 `config/spotbugs/exclude-test.xml`은 테스트에서 잡음인 패턴만 뺀다: 결과를 쓰지 않는 단정, 픽스처 캐스트, 픽스처 SQL. 테스트의 `throws Exception`·`throws Throwable` 선언은 실제 예외로 좁히고 `THROWS_METHOD_THROWS_CLAUSE_BASIC_EXCEPTION`·`THROWS_METHOD_THROWS_CLAUSE_THROWABLE`·`THROWS_METHOD_THROWS_RUNTIMEEXCEPTION` 필터는 제거했다(#330). 필터 항목은 레지스트리에 기록하고 `verifyPolicyExceptions`가 두 필터를 모두 대조한다. 이는 ADR-0020의 SpotBugs 필터 규칙을 넓힌다. 레지스트리의 `<spotbugs>` 항목에 `sourceSet` 속성(기본 `main`)을 두고, 검증기가 필터 파일별로 항목을 대조한다. `class="~.*"` 같은 와일드카드 클래스는 `sourceSet="test"`에서만 허용하고 `main`이면 빌드가 실패한다.
- PMD 테스트 범위 예외 중 `AvoidThrowingRawExceptionTypes`를 풀고 `IllegalStateException`으로 바꾼다. `CognitiveComplexity`(14건)와 `SqliteStorageCountersTest` 시드 카운터 메서드의 `CyclomaticComplexity`(1건)도 헬퍼 분해로 해소해 테스트 범위 예외와 메서드 억제를 제거했다(#326). `AvoidCatchingGenericException`은 작업 스레드·픽스처·JDBC 헬퍼의 포괄 catch 29건을 `Future` 결과 확인과 구체 예외 재던지기로 바꿔 범위 예외에서 제거했다(#330). `CloseResource`(183건)는 범위 예외를 유지한다. 고치려면 테스트 구조를 다시 짜야 하고 얻는 것이 작다.
- CodeQL 작업 이름을 `codeql`로 바꾸고, 이 변경이 병합된 뒤 ruleset "Protect main"의 필수 체크에 넣는다. ADR-0011의 "CodeQL은 비차단" 부분은 이 결정이 대체한다.
- Trivy는 `--ignore-unfixed`를 쓰지 않는다. 수정판이 없는 HIGH/CRITICAL도 PR과 주간 스캔을 실패시키며, 의도적으로 막는 정책이다. 받아들일 취약점은 `.trivyignore.yaml`에 id, 만료일, 사유, 승인자를 적어 예외로 둔다(파일 머리 주석의 형식). 플래그를 뺀 SBOM 스캔은 2026-12-02에 0건이었다.
- PR 게이트 `qodana-pr`는 전체 코드에서 지적이 하나라도 나오면 실패한다. 기준선은 사용하지 않고 야간 전체 스캔은 계속 실행한다. GitHub PR에서 지적 0건일 때 통과하고 지적이 있으면 실패하는지 확인하고, 웜 캐시 실행 시간을 기록한다. 워크플로가 `main`에 병합된 뒤 `Protect main` 필수 체크로 등록한다.
- Qodana의 `qodana.recommended` 프로파일은 테스트 소스를 제외한다. 테스트는 NullAway, SpotBugs, PMD, Error Prone을 포함한 Gradle 검사로 덮는다.

## 측정 (2026-12-02)

| 검사 | 테스트 소스 지적 | 처리 |
|---|---|---|
| NullAway | 205건 | `requireNonNull`, `@Nullable` 싱크, `Nulls.nullValue()`, 필드 초기값으로 수정 |
| SpotBugs | 약 880건 | 필터로 871건 제외, 9건은 코드 수정 |
| PMD `AvoidThrowingRawExceptionTypes` | 31건 | 수정 |

## 변경 (#330, 2026-12-14)

- 테스트의 `throws Exception` 557건과 `throws Throwable` 21건을 `InterruptedException`, `SQLException`, `IOException`, `ExecutionException` 등 실제 예외로 좁혔다. 작업 스레드 실패는 `FutureTask.get()`의 `ExecutionException` 또는 스레드 미처리 예외 핸들러로 테스트 스레드에 전달하고 원래 cause를 보존한다. JDBC 픽스처는 구체 예외를 잡아 롤백하거나 재던지고, 트랜잭션 롤백은 `try/finally`로 유지한다.
- 테스트 범위 PMD `AvoidCatchingGenericException` 예외와 SpotBugs `THROWS_METHOD_*` 테스트 필터·레지스트리 항목을 제거했다. 음성 검증으로 `catch (Exception)`과 `throws Exception` 예제를 임시로 넣어 두 분석기가 모두 검출하는지 확인한 뒤 원복했다.

## 비용

- `io.github.ppzxc.smq.nullboundary`는 `@NullMarked` 없는 테스트 전용 경계 패키지로 두므로 이 패키지 내부에는 NullAway 검사가 적용되지 않는다. `@NullMarked`가 적용된 나머지 테스트 패키지(`io.github.ppzxc.smq`, `storage`, `storage.sqlite`)는 계속 NullAway가 검사한다.
- `evaluate`와 `evaluatePmdArgument` 싱크는 `null`을 받는 `@Nullable Object` 매개변수다. 단정 값이 null인지 보는 테스트가 있어서다.
- 테스트의 새 `CloseResource` 위반은 계속 잡히지 않는다(ADR-0020이 받아들인 비용). `AvoidCatchingGenericException`과 테스트의 포괄 `throws` 선언은 #330에서 범위 예외와 필터를 제거했으므로 이후 위반을 빌드에서 검출한다.
- CodeQL이 필수가 되어 CodeQL 장애가 PR 병합을 막는다.
- 수정판이 없는 취약점이 새로 공개되면 모든 PR이 실패하고, 예외를 등록하기 전까지 병합이 멈춘다.
- Qodana 전체 코드 검사가 차단 검사다. Qodana 장애가 PR 병합을 막을 수 있다.
- Qodana PR 스캔은 Gradle import가 콜드일 때 5분을 넘길 수 있다. 웜 캐시를 복원하고 PR 잡에서는 캐시를 저장하지 않는다.
