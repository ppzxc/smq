# 변이 테스트는 PIT로 영역별로 매일 돌리고 `check`에는 묶지 않는다

스펙 VER-007은 핵심 로직의 테스트가 결함을 잡는지 PIT로 평가하도록 정한다(SHOULD). 지금까지 변이 검증은 `LeaseCounterexampleTest`의 손 변이 한 군데뿐이었다. 라인·브랜치 커버리지 0.90은 테스트가 값을 단정하는지 보지 않는다.

## 결정

- `info.solidsoft.pitest` 1.19.0, pitest 1.30.2, `pitest-junit5-plugin` 1.2.3을 쓴다. Java 25와 JUnit 6에서 동작하는 것을 확인했다.
- `./gradlew pitest -PpitArea=<영역>`으로 영역을 고른다. 영역은 `build.gradle.kts`의 `pitAreas`에 정의한다.

| 영역 | 변이 대상 | 테스트 | 기준선(2026-12-02) |
|---|---|---|---|
| `memory` | `storage.memory.*` | `StorageContractMemoryTest`, `InMemorySmqTest`, `SmqConformanceTest` | 118건, 98%, 약 3분 30초 |
| `sqlite` | `storage.sqlite.*` | `StorageContractSqliteTest`, `storage.sqlite.*`, `SqliteSnapshotTest`, `SqliteSingleProcessLockTest` | 400건, 83%, 7분 41초(2026-12-08) |
| `queue` | `DefaultQueue`, `PullWaiter` | `DefaultQueueTest`, `PullWaiterTest`, `InMemorySmqTest`, `SmqConformanceTest` | 65건, 98%, 약 1분(2026-12-03) |
| `listener` | `QueueListener` | `QueueListenerTest` | 63건, 78%, 8분 32초(2026-12-07) |
| `core` | `DefaultSmq`, `Smq*`, `Validation` 등 나머지 main 클래스와 `storage` 공통 타입 | `ArgumentChecksTest`, `BuilderSmokeTest`, `InMemorySmqTest`, `OutgoingMessagePropertiesTest`, `StorageContractMemoryTest`, `PullResultTest` | 110건, 89%, 3분 3초(2026-12-08) |

- 영역별 `mutationThreshold`는 `memory` 95, `sqlite` 80, `queue` 88, `listener` 74, `core` 85다. 임계값은 측정 기준선보다 낮게 두고 사람이 조정한다. 처음 도입할 때(임계값 70, 기준선 77~78%)는 임계값을 90으로 바꿔 돌려 `Mutation score of 78 is below threshold of 90`으로 실패하는 것을 확인했다.
- `check`에는 연결하지 않는다. `.github/workflows/test-mutation-daily.yml`이 매일 04:00 UTC에 영역별 매트릭스로 돌리고 `workflow_dispatch`로도 실행한다. 리포트는 아티팩트로 올린다.
- PIT를 돌릴 때만 `junit.jupiter.extensions.autodetection.enabled=false`를 준다. 자동 등록되는 확장은 `StopAfterTimeout` 하나이고, 시간 제한이 한 번 나면 남은 테스트를 건너뛴다. 무한 반복 변이체가 뒤 변이체의 판정을 가리지 않게 하려는 것이다.
- `SqliteSigkillTest`는 어느 영역의 테스트에도 넣지 않았다. 프로세스를 죽이는 테스트라 변이 판정에 맞지 않다고 보았고, 넣어서 측정해 보지는 않았다.

## 측정에서 얻은 것

- 영역을 나누지 않고 `smq.*` 테스트 전체를 한 번에 돌리면 35분이 지나도 끝나지 않았고 중간에 중단했다. 로그에는 시간 제한으로 종료된 minion이 17건 쌓였다. 변이체 하나당 돌아가는 테스트가 많아서라고 추정하며, 원인은 가르지 않았다.
- `sqlite`에서 `StorageContractSqliteTest` 하나만 쓰면 406건 중 49%(미커버 125건)였고, `storage.sqlite.*` 테스트를 더하면 78%(미커버 39건)로 올랐다. 계약 테스트만으로는 내부 클래스를 덮지 못한다.

## 상향(2026-12-02, #303)

- `memory`의 77%에서 92%로의 상승은 테스트를 새로 쓴 것이 아니라 테스트 범위를 넓힌 덕분이다. 계약 테스트만으로는 `exists`, `delete`, `options`에 닿지 않아 무커버 변이가 18건 있었다.
- 새로 쓴 테스트는 `exists`·`delete`·`options` 계약, lease 토큰과 데드레터 ID의 증가 순서, 연산 뒤 lock 해제, 깨움 호출, 큐 신호 정리다. 값이 아니라 호출 횟수와 순서를 단정한다.
- 남은 `memory` 생존 변이 2건(`delete`의 상수 반환)은 동치 변이체다. 원래 반환값과 같은 값으로 바꾸기 때문이다.
- 남은 `queue` 생존 변이 6건은 `nanoTime` 경계(`<=`, `<`)와 폴링 간격 계산이라 시간에 기대지 않고는 단정할 수 없다.
- `sqlite`에 `SqliteSnapshotTest`와 `SqliteSingleProcessLockTest`를 더해 78%에서 84%로 올렸고, 시간은 7분 47초에서 약 25분으로 늘었다. `SqliteSmqTest`와 `SqliteSampleConformanceTest`까지 더하면 25분 제한에 걸려 결과가 나오지 않았다. 워크플로 제한을 60분으로 늘렸다. 남은 생존 변이 약 65건은 로깅 호출, 자원 닫기, 경계 비교, 파라미터 바인딩이며 분류하지 않았다.
- `listener` 변이 63건 중 10건은 테스트 실패, 39건은 시간 제한으로 검출됐다. 8건은 생존했고 6건은 테스트가 해당 코드를 실행하지 않았다.
- 당시 JaCoCo 게이트는 라인 0.90에서 0.96으로 올렸고 분기는 0.90을 유지했다(측정 97.26%, 90.98%). 놓친 분기 55개는 대부분 I/O 실패와 닫기 경로의 로깅이라 테스트로 만들기 어렵다.

## 대기 시계 주입 (#306)

- `PullWaiter`에 내부 `LongSupplier` 시계를 주입해 기한 경계와 남은 시간 계산을 실제 시간 경과 없이 검증한다. 공개 API는 바뀌지 않았다.
- queue PIT는 64건 중 58건(91%)에서 65건 중 64건(98%)으로 올랐다. 남은 변이는 `pauseFor`가 준비 시각과 폴링 간격이 같은 경우 `<`를 `<=`로 바꿔도 결과 시간이 같아서 생기는 동치 변이다.
- 단조 시계 검증은 `sleep`을 쓰지 않는다.

## JaCoCo 분기 게이트 (#307)

- 스냅샷 부모 경로가 파일인 경우의 I/O 실패와 루트 경로 거부를 검증한다.
- 전체 테스트 분기율은 90.98%(555/610)에서 91.15%(556/610)로 올랐다. 게이트를 0.90에서 0.91로 올렸고, 실측치보다 0.15%p 낮다.
- 93% 목표는 아직 못 채웠다. 나머지 분기 중 일부는 SQLite/JDBC 또는 파일 채널의 close·lock 해제 실패 로그 경로다. 파일 채널을 직접 여는 현재 구현에는 이를 결정적으로 주입할 seam이 없다. 그 seam 추가는 별도 설계가 필요하다.

## 나머지 main 클래스 확장 (#310)

- `DefaultSmq`, `Smq`와 중첩 빌더, `BuilderSettings`, `Validation`, 메시지·옵션·결과·예외 타입, `storage` 공통 타입을 `core` 영역으로 묶어 `pitAreas`와 `.github/workflows/test-mutation-daily.yml` 매트릭스에 추가했다.
- `SqliteSmqTest`와 `storage.*Test` 전체를 포함하면 18분 11초가 걸렸고, `QueueListenerTest`를 포함하면 스레드·대기 테스트 반복으로 무관한 변이까지 `TIMED_OUT`이 발생해 9분 16초가 걸렸다. SQLite 닫기 후 재열기 검증을 `BuilderSmokeTest`에, `ListenerOptions` 한도·재시도 지연 경계 검증을 `ArgumentChecksTest`에 추가해 두 느린 테스트 클래스를 제외했다.
- 로컬 기준선은 110건 중 98건 검출(89%, `KILLED` 96건·`TIMED_OUT` 2건, 생존 11건·미커버 1건), 3분 3초다. 임계값은 기준선보다 4%p 낮은 85로 정했다.

## sqlite 실행 시간 단축 (#308)

`c720e1c` 기준선에서 4코어 로컬 `sqlite` PIT는 22분 48초(Gradle 23분 20초)가 걸렸고 400건 중 338건(85%, `KILLED` 326·`TIMED_OUT` 12·`SURVIVED` 45·`NO_COVERAGE` 17)이었다. 같은 커밋의 CI 실행(`47993082374`)은 331/400(83%, 7분 13초)으로, 로컬 `TIMED_OUT` 12건 중 5건은 `Deadline` 시간 초과였고 7건은 느린 테스트가 무관한 변이에서 시간 제한을 넘겨 생긴 거짓 타임아웃이었다.

| 테스트 클래스 | 기준 시간(초) | 테스트 수 | 기준 PIT 킬 | 변경 후 시간(초) | 변경 후 킬 |
|---|---:|---:|---:|---:|---:|
| `SqliteSnapshotTest` | 22.020 | 40 | 14 | 0.664 | 14 |
| `StorageContractSqliteTest` | 11.814 | 242 | 50 | 9.432 | 49 |
| `TransactionExecutorTest` | 9.933 | 49 | 42 | 9.777 | 42 |
| `SqliteSingleProcessLockTest` | 5.358 | 19 | 7 | 0.272 | 8 |
| `SqliteStorageTest` | 1.678 | 71 | 173 | 1.415 | 170 |
| `SqliteStorageCountersTest` | 0.596 | 17 | 13 | 0.584 | 15 |
| `SqliteSchemaModuleTest` | 0.318 | 23 | 19 | 0.265 | 19 |
| `TransactionExecutorReadTest` | 0.196 | 11 | 8 | 0.172 | 7 |
| `DeadlineTest` | - | - | - | 0.005 | 7 |
| 합계 | 51.913 | 472 | 326 | 22.586 | 331 |

- `SqliteSnapshotTest`의 동시성 스트레스 테스트 13건(기준 PIT 0킬)을 `SqliteSnapshotConcurrencyTest`로 분리했다.
- `SqliteSingleProcessLockTest`의 자식 JVM 테스트 3건(기준 PIT 0킬)을 `SqliteCrossProcessLockTest`로 분리하고, 외부 연결 읽기 거부 테스트에 `PRAGMA busy_timeout = 0`을 설정해 3초 기본 대기를 없앴다. 분리한 두 테스트 클래스는 `check`에서 그대로 실행한다.
- `DeadlineTest`를 추가하고 `TransactionExecutorReadTest`에 다른 스레드 락 해제 검증을 추가해 `TIMED_OUT` 12건을 0건으로 줄였다.
- 변경 뒤 로컬 4코어 PIT는 7분 41초(Gradle 7분 55초)로 줄었고, 400건 중 331건(`KILLED` 331, `TIMED_OUT` 0, `SURVIVED` 51, `NO_COVERAGE` 18)으로 83%를 유지했다. 10분 목표를 충족했으므로 `StorageContractSqliteTest`의 `Durability` 이중 실행은 나누지 않았다.

## 비용

- 변이 점수는 정확성을 보증하지 않는다. 살아남은 변이체 중에는 동치 변이체가 있고, 사람이 하나씩 판단해야 한다.
- 영역을 늘리거나 테스트를 바꾸면 기준선과 임계값을 다시 재야 한다.
- 점수는 하루에 한 번 갱신된다. PR에서는 회귀가 보이지 않는다.
