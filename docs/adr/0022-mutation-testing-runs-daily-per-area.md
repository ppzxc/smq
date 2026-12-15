---
status: accepted
date: 2026-12-09
decision-makers: ppzxc
---

# 변이 테스트는 PIT로 영역별로 매일 돌리고 check에는 묶지 않는다

## Context and Problem Statement

스펙 VER-007은 핵심 로직의 테스트가 결함을 잡는지 PIT로 평가하도록 정한다(SHOULD). 라인·브랜치 커버리지는 값 단정을 보지 못한다. 전체 테스트를 한 번에 돌리면 35분이 지나도 끝나지 않아 영역을 나눌 필요가 있었다.

## Considered Options

* 전체 일괄 실행
* 영역별 매일 실행
* `check`에 연결

## Decision Outcome

We chose option "영역별 매일 실행", because 전체 실행은 끝나지 않았고 PR마다 돌리기에는 비용이 크다. `memory`·`sqlite`·`queue`·`listener`·`core`마다 대상·테스트·임계값을 `pitAreas`에 둔다. `.github/workflows/test-mutation-daily.yml`이 매일 04:00 UTC에 영역 매트릭스로 실행하고 리포트를 아티팩트로 남긴다.

PIT에서만 JUnit 확장 자동 탐지를 꺼서 `StopAfterTimeout`이 무한 반복 변이체 뒤의 판정을 가리지 않게 한다. 프로세스를 죽이는 `SqliteSigkillTest`는 뺀다. PIT 실행은 `check`에 묶지 않지만 대상 이름이 낡지 않도록 `validatePitTargets`는 `check`에 묶는다.

### Consequences

* Good, because 영역별 실행 시간을 제한하고 기준선보다 낮춘 임계값으로 점수 회귀를 매일 잡는다.
* Bad, because 점수는 하루에 한 번만 갱신돼 PR에서는 회귀가 보이지 않는다. 동치 변이체는 사람이 판단해야 하고 영역·테스트를 바꾸면 기준선과 임계값을 다시 재야 한다.

### Confirmation

`build-logic/src/main/kotlin/smq.pitest.gradle.kts`가 영역·임계값·PIT 버전을 정의하고 `test-mutation-daily.yml`이 이를 실행한다. `validatePitTargets`가 리터럴 대상 클래스·테스트의 소스 존재를 `check`에서 확인하고 와일드카드 대상은 PIT가 해석한다. `SmqConformanceTest`는 연산별 테스트로 나뉘어 `memory`·`queue` 대상도 실제 소스를 가리킨다. 임계값 실패가 곧바로 PR을 막지는 않는다.

## More Information

결정과 워크플로가 매일이므로 파일명의 `weekly`를 `daily`로 바로잡았다. #303·#306~#310에서 테스트 보강, 시계 주입, sqlite 시간 단축, 생존 변이 분류, `core` 영역 추가를 거쳤다.
