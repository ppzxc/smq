---
status: accepted
date: 2026-12-25
decision-makers: ppzxc
---

# 정적 분석 규칙은 모두 켜고 끄는 규칙만 사유와 함께 등록한다

## Context and Problem Statement

PMD는 고른 규칙만 MUST·SHOULD 룰셋에 담았고 나머지는 `pmdMainAll`·`pmdTestAll` 참고 보고로만 냈다. Error Prone은 기본값이 꺼짐인 검사를 켜지 않았고 javac는 일부 lint만 썼다. 다시 재 보니 PMD Java 규칙 300개 중 110개만 켜져 있었고, 꺼진 규칙 대부분은 위반이 없었다. 왜 꺼져 있는지 기록이 없어 정한 것인지 빠뜨린 것인지 구분할 수 없었다.

## Considered Options

* 고른 규칙만 켜는 룰셋을 유지하고 참고 보고를 주기적으로 검토한다
* 모두 켜고 제외만 등록한다

## Decision Outcome

We chose option "모두 켜고 제외만 등록한다", because 꺼진 규칙마다 사유가 남고 도구를 올릴 때 새 규칙이 저절로 켜지기 때문이다.

* PMD는 `config/pmd/all.xml`로 Java 범주 8개를 모두 켜고 main·test·verification 소스 세트에서 빌드를 막는다. test에서만 끄는 규칙은 `config/pmd/test.xml`에 둔다. MUST·SHOULD 룰셋과 `All` 참고 태스크는 삭제한다.
* Error Prone은 기본값이 꺼짐인 검사와 제안 수준 검사까지 경고로 켠다. 끄는 검사는 `config/errorprone/checks.cfg`에, main이 아닌 소스 세트에서만 끄는 검사는 `config/errorprone/test.cfg`에 `OFF`로 적는다.
* javac는 `-Xlint:all -Werror`를 쓴다. 테스트는 자원을 일부러 직접 닫아 닫힌 뒤의 동작을 확인하므로 main이 아닌 소스 세트에서 `try` lint만 끈다. 이 제외는 `smq.compiler-checks.gradle.kts`에 있고 레지스트리가 대조하지 않는다.

제외는 다른 규칙과 모순될 때, 프로젝트가 정한 규약과 충돌할 때, 이 라이브러리에 해당하지 않을 때, 고쳐도 코드가 나아지지 않을 때만 둔다. PMD와 Error Prone 제외는 `config/policy/policy-exceptions.xml`에 `<policy>`로 사유를 적고 검증기의 허용 목록에도 추가한다.

ADR-0025는 Error Prone 비활성화를 승인자와 재검토일이 있는 `<config>`로만 등록하게 했다. 이 결정부터 규칙 전체를 끄는 PMD·Error Prone 제외는 승인자와 재검토일 없이 `<policy>`로 등록하고, 제외를 추가한 PR의 리뷰가 승인을 대신한다. 특정 코드의 위반을 숨기는 억제는 여전히 승인 기록이 있는 항목으로만 등록한다.

### Consequences

* Good, because 꺼진 규칙과 그 사유가 한 파일에 모이고, 사유 없이 규칙을 끄면 빌드가 실패한다.
* Bad, because PMD나 Error Prone을 올리는 PR은 새 규칙 때문에 실패할 수 있다. 그 PR에서 코드를 고치거나 제외 사유를 등록해야 한다.

### Confirmation

`./gradlew check`가 `pmdMain`·`pmdTest`·`pmdVerification`과 컴파일 검사를 실행한다. `verifyPolicyExceptions`가 `config/pmd`와 `config/errorprone`의 제외를 레지스트리와 대조하고 `PolicyExceptionsTest`가 그 대조를 시험한다.

## More Information

이 결정은 PMD, Error Prone, javac lint만 다룬다. SpotBugs 추가 플러그인, CodeQL `security-and-quality`, Trivy MEDIUM·LOW, Qodana의 권장 밖 검사는 검토하지 않았다.

이 결정은 ADR-0025의 허용 목록 범위와 MUST·SHOULD 룰셋 구성을 대체한다. 승인 예외와 설정 정책을 구분한다는 결정은 유지한다.
