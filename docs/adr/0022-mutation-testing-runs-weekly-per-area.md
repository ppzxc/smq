# 변이 테스트는 PIT로 영역별로 주 1회 돌리고 `check`에는 묶지 않는다

스펙 VER-007은 핵심 로직의 테스트가 결함을 잡는지 PIT로 평가하도록 정한다(SHOULD). 지금까지 변이 검증은 `LeaseCounterexampleTest`의 손 변이 한 군데뿐이었다. 라인·브랜치 커버리지 0.90은 테스트가 값을 단정하는지 보지 않는다.

## 결정

- `info.solidsoft.pitest` 1.19.0, pitest 1.30.2, `pitest-junit5-plugin` 1.2.3을 쓴다. Java 25와 JUnit 6에서 동작하는 것을 확인했다.
- `./gradlew pitest -PpitArea=<영역>`으로 영역을 고른다. 영역은 `build.gradle.kts`의 `pitAreas`에 정의한다.

| 영역 | 변이 대상 | 테스트 | 기준선(2026-12-02) |
|---|---|---|---|
| `memory` | `storage.memory.*` | `StorageContractMemoryTest` | 118건, 77%, 46초 |
| `sqlite` | `storage.sqlite.*` | `StorageContractSqliteTest`, `storage.sqlite.*` | 406건, 78%, 7분 47초 |
| `queue` | `DefaultQueue`, `PullWaiter` | `DefaultQueueTest`, `PullWaiterTest`, `InMemorySmqTest` | 64건, 78%, 1분 23초 |

- 영역마다 `mutationThreshold`를 70으로 둔다. 기준선보다 7~8점 낮아서 점수가 떨어지면 실패하고, 올리는 것은 사람이 한다. 임계값을 90으로 바꿔 돌리면 `Mutation score of 78 is below threshold of 90`으로 실패하는 것을 확인했다.
- `check`에는 연결하지 않는다. `.github/workflows/mutation.yml`이 월요일 04:00 UTC에 영역별 매트릭스로 돌리고 `workflow_dispatch`로도 실행한다. 리포트는 아티팩트로 올린다.
- PIT를 돌릴 때만 `junit.jupiter.extensions.autodetection.enabled=false`를 준다. 자동 등록되는 확장은 `StopAfterTimeout` 하나이고, 시간 제한이 한 번 나면 남은 테스트를 건너뛴다. 무한 반복 변이체가 뒤 변이체의 판정을 가리지 않게 하려는 것이다.
- `SqliteSigkillTest`는 어느 영역의 테스트에도 넣지 않았다. 프로세스를 죽이는 테스트라 변이 판정에 맞지 않다고 보았고, 넣어서 측정해 보지는 않았다.

## 측정에서 얻은 것

- 영역을 나누지 않고 `smq.*` 테스트 전체를 한 번에 돌리면 35분이 지나도 끝나지 않았고 중간에 중단했다. 로그에는 시간 제한으로 종료된 minion이 17건 쌓였다. 변이체 하나당 돌아가는 테스트가 많아서라고 추정하며, 원인은 가르지 않았다.
- `sqlite`에서 `StorageContractSqliteTest` 하나만 쓰면 406건 중 49%(미커버 125건)였고, `storage.sqlite.*` 테스트를 더하면 78%(미커버 39건)로 올랐다. 계약 테스트만으로는 내부 클래스를 덮지 못한다.

## 비용

- 변이 점수는 정확성을 보증하지 않는다. 살아남은 변이체 중에는 동치 변이체가 있고, 사람이 하나씩 판단해야 한다.
- 영역을 늘리거나 테스트를 바꾸면 기준선과 임계값을 다시 재야 한다.
- 점수는 주 1회만 갱신된다. PR에서는 회귀가 보이지 않는다.
- `DefaultSmq`, `Validation` 등 나머지 main 클래스는 아직 변이 대상이 아니다.
