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

`build-logic/src/main/kotlin/smq.pitest.gradle.kts`가 영역·임계값·PIT 버전을 정의하고 `test-mutation-daily.yml`이 이를 실행한다. `validatePitTargets`가 리터럴 대상 클래스·테스트의 소스 존재를 `check`에서 확인하고 와일드카드 대상은 PIT가 해석한다. 연산별로 나뉜 `InMemorySmq*Test`와 계약 테스트 `StorageContract*MemoryTest`·`StorageContract*SqliteTest`를 와일드카드로 포함해 분리된 테스트가 누락되지 않게 한다. 임계값 실패가 곧바로 PR을 막지는 않는다.

## More Information

결정과 워크플로가 매일이므로 파일명의 `weekly`를 `daily`로 바로잡았다. #303·#306~#310에서 테스트 보강, 시계 주입, sqlite 시간 단축, 생존 변이 분류, `core` 영역 추가를 거쳤다.

2026-12-16 재조정한 임계값(#311)은 2026-12-09~12의 성공한 일간 실행 4회에서 영역별 점수와 PIT 실행 시간을 모았다. #311의 "주간 실행"은 워크플로가 매일로 바뀌기 전 표현이므로 일간 실행 4회를 기준선으로 삼았다. 이 4회는 테스트 분리 이전의 정상 설정에서 측정했다.

| 영역 | 점수 (4회) | 최저 점수 | PIT 시간 (4회) | 임계값 |
| --- | --- | --- | --- | --- |
| `core` | 89, 88, 89, 88 | 88 | 2분 46초, 2분 50초, 2분 12초, 2분 46초 | 85 |
| `memory` | 98, 98, 98, 98 | 98 | 2분 40초, 2분 43초, 2분 51초, 2분 53초 | 95 |
| `queue` | 93, 93, 93, 93 | 93 | 1분 12초, 1분 9초, 1분 11초, 1분 17초 | 90 |
| `sqlite` | 93, 93, 93, 93 | 93 | 2분 38초, 2분 52초, 2분 17초, 2분 43초 | 90 |
| `listener` | 78, 78, 78, 78 | 78 | 6분 30초, 6분 57초, 6분 56초, 6분 46초 | 75 |

임계값은 영역별 최저 점수에서 3점 낮춘 값이다. 점수 변동 폭은 `core` 1점, 나머지 영역 0점으로 3점을 넘은 영역이 없다. 2026-12-13~16 실행의 급락은 테스트 분리 뒤 PIT 대상 테스트 목록이 낡아 일부 테스트가 빠진 결과였으므로, 와일드카드 대상으로 고친 뒤 현재 코드에서 `core` 89%·`sqlite` 90%·`queue` 93%를 다시 확인했고 `memory` 95%·`listener` 78%는 2026-12-16 일간 실행에서 확인했다.
