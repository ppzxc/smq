# 검사 억제의 승인 기록은 검증되는 레지스트리 한 곳에 둔다

검사 억제는 `@SuppressWarnings`와 같은 선언에 붙인 `@PolicyException` 짝으로 기록했다(스펙 9.4). `@PolicyException`은 303개였고 283개(93%)가 테스트에 있었다. `PMD.CloseResource`, `AvoidCatchingGenericException`, `AvoidThrowingRawExceptionTypes` 세 규칙이 87%를 차지했다. `approvedBy`는 전부 `ppzxc`, `reviewBy`는 거의 전부 `2027-11-26`이어서 항목마다 적은 값이 정보를 담지 못했다. `@PolicyException`은 export된 패키지 `io.github.ppzxc.smq`에 있어 내부 빌드 정책이 공개 API로 새고 있었다. Error Prone 억제는 별도로 인접 주석(ADR-0011)과 `CommentPolicyRule`의 하드코딩 허용 목록으로 관리해 예외 관리 장소가 둘이었다.

## 결정

- `@PolicyException`과 `@PolicyExceptions`를 삭제한다. 코드에는 도구가 읽는 `@SuppressWarnings`만 남긴다.
- 승인 기록은 `config/policy/policy-exceptions.xml` 한 파일에 둔다. 항목은 두 종류다.
  - `entry`: 소스 경로, 멤버(`Class#method(ParamType,...)`, 중첩은 `Outer.Inner#method()`, 생성자는 `#<init>()`, 필드는 `Class#field`, 클래스 자체는 `Class`), 규칙이 키다. 오버로드는 매개변수 단순 타입명으로 구분한다. 같은 이름의 새 오버로드에 같은 규칙 억제를 더하면 새 항목이 없어 실패한다. 지역 변수·매개변수 억제는 감싸는 멤버로 기록한다.
  - `scoped`: 소스 세트 전체에서 PMD 규칙을 제외한다. 반복되는 테스트 패턴용이며 `smq.java-quality`가 소스 세트별 PMD 규칙 파일을 생성해 적용한다. 같은 소스 세트에서 이 규칙을 `@SuppressWarnings`로 또 억제하면 실패한다.
- 모든 항목은 `rule`, 사유(요소 본문), `approvedBy`, `reviewBy`를 가진다. `reviewBy`는 ISO-8601 날짜이고 지났거나 오늘부터 1년을 넘으면 실패한다.
- `verifyPolicyExceptions`(Gradle, `check`에 연결)가 javac Tree API로 모든 소스 세트의 `@SuppressWarnings` 값을 수집해 레지스트리와 대조한다. 레지스트리에 없는 억제, 코드에 없는 항목(고아), 중복, 만료, 형식 오류, `@SuppressWarnings("PMD")` 같은 포괄 억제가 모두 빌드 실패다. PMD 규칙이 아니라 별도 task인 이유는 PMD가 파일 단위이고 증분 분석 때 고아를 판정할 수 없기 때문이다. 오늘 날짜가 task 입력이라 날짜가 바뀌면 다시 실행된다.
- 같은 task가 `build-logic/src`의 Kotlin `@Suppress`를 Kotlin 파서로 읽고 `entry`와 대조한다. 표현식 억제는 감싸는 선언 뒤에 `@표현식`을 붙여 선언 전체의 억제와 구분한다.
- Error Prone·javac 억제도 같은 레지스트리로 옮기고 인접 주석과 `CommentPolicyRule`의 허용 목록을 삭제한다. 이것이 ADR-0011의 "인접 주석으로 설명" 규정을 대체한다.
- 승인 증거는 레지스트리에 그 줄을 추가한 PR의 승인이다. `approvedBy`는 이 PR 승인자를 적는 문자열이며 도구가 신원을 증명하지 않는다.

## 근거와 비용

- 반복되는 테스트 억제 268건이 `scoped` 4건이 되고, 사유가 제각각인 main 25건(PMD 19, Error Prone 6)과 테스트 15건은 `entry`로 남는다. 짝이 되는 `@SuppressWarnings`가 없던 `@PolicyException` 선언 9곳은 기록할 억제가 없어 그대로 삭제했다.
- `scoped` 규칙은 해당 소스 세트의 새 위반도 막지 않는다. 테스트에서 이 네 규칙의 신규 위반은 더 이상 잡히지 않는다. 이 비용을 받아들인다.
- 멤버 이름, 매개변수 타입, 파일 경로를 바꾸면 빌드가 실패하고 레지스트리를 고치게 된다. 이는 재확인 장치다. 매개변수 타입만 바꿔도 항목을 갱신해야 하는 노이즈를 받아들인다.
- 지역 변수 억제는 소스를 직접 파싱하므로 허용한다(스펙 9.4의 이전 금지는 클래스 파일 보존 제약 때문이었다).
- `PolicyException` 삭제는 공개 API 변경이다. 외부에서 이 어노테이션을 쓰는 사용자가 있으면 컴파일이 깨지므로 릴리스 노트에 기록한다.

## SpotBugs 필터

`config/spotbugs/exclude.xml`의 `<Match>`도 같은 레지스트리의 `<spotbugs class member rule>` 항목으로 기록한다. `member`는 `Method`나 `Field`의 이름이고 메서드에 `params`가 있으면 `name(params)`다. `rule`은 `Bug pattern` 문자열 그대로다. `verifyPolicyExceptions`가 필터의 각 `<Match>`와 항목을 대조해 누락, 고아, 중복, 만료를 실패로 처리한다. 필터 안의 설명 주석은 사유가 레지스트리로 옮겨져 삭제했다.

## 남은 한계

빌드·CI 설정 변경으로 검사를 끄는 것은 여전히 금지이고 PR 리뷰로만 막는다. 플러그인은 루트 프로젝트에만 적용할 수 있고 다른 프로젝트에 적용하면 구성 단계에서 실패한다. 다중 프로젝트로 넓히려면 프로젝트별 항목 필터가 필요하다. 소스 세트는 Gradle의 소스 세트 구성에서 가져오므로 커스텀 소스 디렉터리도 지원한다.

오버로드 서명은 소스에 적힌 매개변수 타입 표기를 쓴다. 소스를 파싱만 하고 타입을 해석하지 않으므로 패키지가 다른 같은 이름의 타입은 구분하지 못한다.
