# 공개 API 호환성은 Japicmp로 검사한다

smq는 0.0.1을 Maven Central에 발행했다. 다음 릴리스부터 공개 API의 소스 호환성 파괴를 자동으로 확인할 수 있다.

## 결정

- Japicmp Gradle 플러그인으로 현재 JAR과 Maven Central의 직전 기준 JAR을 비교한다.
- 0.0.1을 첫 기준선으로 삼는다. Linux CI와 릴리스 워크플로는 직전 GitHub Release 태그를 기준선으로 읽는다.
- Linux CI와 공개 릴리스 워크플로에서 `apiCompatibility`를 실행한다. 모듈이 공개하는 `io.github.ppzxc.smq`의 접근 가능한 타입을 비교한다. `check`는 검사 대상 패키지가 배포 JAR의 모듈 선언과 일치하는지 확인한다. 누락된 의존 클래스는 JSpecify 같은 선택적 컴파일 API를 위해 무시한다.
- 소스 또는 바이너리 비호환 변경은 실패시킨다. 호환 가능한 추가는 자동 차단하지 않는다.
- 공개 API 비호환 예외는 허용하지 않는다. `config/policy/policy-exceptions.xml`은 코드 검사 억제 승인만 기록하므로 API 변경 예외를 넣지 않는다. 비호환 변경은 새 호환 API를 추가하거나 다음 메이저 릴리스로 미룬다.

## 결과

- Linux CI와 공개 릴리스 검사는 Maven Central에서 기준 JAR을 내려받으므로 네트워크 접근이 필요하다. 다운로드한 파일은 `build/` 아래에 캐시된다.
- Japicmp는 공개 API의 바이너리 및 소스 호환성 변화를 찾는다. 동작 변경은 검출하지 않는다.
- 릴리스 게이트는 Japicmp rich report의 `BinaryIncompatibleRule`과 `SourceIncompatibleRule`로 비호환 변경만 실패시킨다. `failOnSourceIncompatibility`는 호환 가능한 추가까지 막으므로 켜지 않는다.
- `0.0.1` 구현과 호출 코드의 호환성을 유지하기 위해 `Smq.snapshot(Path)`는 기본 메서드로 추가하고 `Smq.SqliteBuilder.lockWaitFloor(Duration)`는 공개한다.
