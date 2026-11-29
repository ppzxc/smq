# 벤치마크·무작위 검증 전환표

새 기준선과 초기 비교 결과는 [초기 비교 보고서](../benchmark-results/initial/comparison.md)와 [릴리스 기준선](../smoke-harness/release-baseline.json)에 보존한다. 측정 절차와 실행 명령은 [스모크 하네스 안내](../smoke-harness/README.md)에 있다.

## 성능 판정 기준

아래 80%·70%·120% 값은 기존 수치를 새 측정 정의에 옮기기 위해 제안한 임시값이다. 승인된 제품 SLO가 아니며, 현재 릴리스 실행에서는 정보용으로만 출력한다.

| 이전 항목 | 이전 판정 | 임시 비교값 | 상태 |
|---|---|---|---|
| 고정 프로파일 S1/S2 처리량 floor | 워크로드별 절대 msg/s 하한 | 승인된 회귀 기준 대비 처리량 80% 이상 | 새 synthetic 프로파일은 대표 워크로드로 승인되지 않았다. 절대 제품 목표는 별도로 정하고 그 전까지 보고 전용이다. |
| S1 백로그 깊이 | 빈 큐 처리량 대비 100만 건 큐 처리량 70% 이상 | 정산 backlog/empty 비율 70% 이상 | 후보 수치다. 반복 간 변동을 확인하기 전까지 차단 기준으로 쓰지 않는다. |
| S3 POWER_LOSS p99 지연 | 기존 P1 부하에서 p99 10ms 이하 | 승인된 기준 대비 p99 최대 120%, 빈 큐만 적용 | 부하 정의가 달라 10ms를 이식하지 않았다. 후보 120% 값도 아직 차단 기준이 아니다. |
| 무작위 벤치의 처리량·p50/p99 | 기록만 하고 판정하지 않음 | 새 하네스 반복 표본과 함께 기록 | 시드 soak는 내구성/상태 불변식 검증이며 릴리스 성능 목표가 아니다. |

현재 [release-baseline.json](../smoke-harness/release-baseline.json)은 승인된 릴리스 태그 `0.0.1` (`9fd304390bf580cb31ff6d33a37e54f4a52ad33b`)의 48개 원시 표본에서 만들었다. 기준 출처는 승인 릴리스로 기록했지만, 활성 기준선 승격과 성능 판정은 여전히 provisional/report-only다. 전체 원시 보고서, 조건별 표본, 수집 메타데이터는 [릴리스 기준 측정](../benchmark-results/initial/approved-release-0.0.1-tag-9fd3043/)에 있다. 이전 feature branch `0db7e18` 기준선과 네 개의 과거 임시 기준 미달은 역사적 정보이며 승인된 성능 실패가 아니다.

통계 게이트는 한 실행에 16개 부하 조건(내구성 2 × 큐 종류 4 × 깊이 2)을 두고, 비교 family 48개를 검사한다: publish 16개, settle 16개, 빈 큐 p99 8개, backlog/empty settle 비율 8개다. `run-paired-release-suite.sh`는 같은 지정 장비에서 reference와 candidate를 쌍으로 실행하고 쌍 번호마다 먼저 실행하는 쪽을 번갈아 세 번 선별한다. Holm 보정된 구간이 경계와 겹치는 조건만 새 reference/candidate 10쌍으로 확인한다. 확인 단계의 Holm family는 선택 셀만 측정하더라도 48개로 유지한다.

두 단계의 family-wise 오판 한도는 총 5%이며 선별과 확인에 각각 2.5%를 배정한다. 처리량과 빈 큐 p99는 쌍별 로그 비율의 Student-t 구간으로, settle 깊이 비율은 각 실행의 backlog/empty settle 비율 로그 구간으로 판정한다. 최종 보고서는 각 비교에 Holm 조정 p값과 조정 구간을 남긴다. 확인 단계의 최종 상태는 확인의 새 10쌍만 사용한다. 경계에 계속 걸치면 `INCONCLUSIVE`로 보고하고 기준선 승격을 허용하지 않는다.

현재 값은 임시 수치이므로 `MET`, `REGRESSION`, `INCONCLUSIVE` 모두 성능 정보로만 보고한다. 기준선 승격에는 합의된 제품 기준과 결과 보고서 검토가 필요하다. 최신 승인 릴리스가 장비에서 실행되지 않으면, 전체 required CI가 녹색인 가장 최근 main SHA를 `green-main` reference로 측정하고 manifest와 기준선에 해당 SHA를 기록한다. 이전 반복을 쌍으로 맞춘 과거 분석은 교차 측정이 아니므로 탐색용으로만 해석한다.

초기 세 번 표본의 변동 분석은 임시 기준을 차단 기준으로 쓰기 어렵다는 점을 보여준다. 변동계수(CV)가 20%를 넘은 셀은 후보 publish 처리량 4/16, settle 처리량 5/16, 이전 기준 publish 8/16, settle 10/16이었다. 깊이 비율은 이전 기준 4/8, 후보 3/8 셀에서 CV가 20%를 넘었다. p99 CV 최대는 이전 기준 23.6%, 후보 22.4%였다. 이는 n=3 표본의 CV 요약이지 안정된 분포 추정이나 신뢰구간이 아니다.

지정 호스트의 기존 보고서는 기준선 수립이나 차단 판정의 증거가 아니다. 보고서에 원시 표본, 호스트, 파일시스템, revision을 보존한다. 데이터 누락·손상·환경 불일치는 측정 유효성 오류로 실패 처리하고, 임시 성능 한계 미달은 보고 전용이다.

## 무작위 하네스 불변식의 대응

무작위 하네스의 임의 조합 실행은 제거했다. 아래의 결정적 계약·보존 테스트는 남지만, 여러 동작을 무작위 순서로 엮는 탐색 범위와 완전히 같은 보장은 아니다.

| 이전 검사 | 남기는 결정적 검증 | 새 내구성 하네스의 역할 |
|---|---|---|
| 성공 발행의 유실·dead letter 이중 ACK 없음 (`LOSS`) | `StorageConservationPropertiesTest`, 저장소 계약 테스트, `SmqConformanceTest` | JVM 강제 종료 복구와 모의 저장소 손실의 확인된 완료 원장 검증 |
| 발행하지 않은 메시지나 바뀐 payload/header 없음 (`GHOST`) | `OutgoingMessagePropertiesTest`, 저장소 계약 및 공개 API conformance | 복구 스모크가 복구 전후 메시지 식별과 외부 완료 원장을 비교 |
| 정당하지 않은 중복·deliveryCount 공백·ACK 뒤 재전달 없음 (`DUPLICATE`) | 리스 만료·전달 횟수·정산 결과를 다루는 `SmqConformanceTest`, `LeaseCounterexampleTest` | `recovery` 시나리오가 미정산 메시지 재전달과 확인된 정산 보존을 검증 |
| reject/최대 전달 횟수와 dead letter 이동·헤더 일치 (`DEAD_LETTER`) | `SmqConformanceTest`와 저장소 계약의 최대 전달 횟수·dead letter 테스트 | RabbitMQ 비교 하네스의 queue-policy 시나리오만 비교 용도로 실행 |
| 발행 지연·NACK 지연 준수 (`DELAY`) | 가상 시계 기반 `SmqConformanceTest`, `MutableClock` 테스트 | 내구성 복구는 지연 스케줄러의 무작위 조합을 대체하지 않는다 |
| 단일 활성 컨슈머 lease 중 다른 청크 차단 (`SINGLE_ACTIVE`) | `SmqConformanceTest`의 단일 활성 컨슈머 계약 | 새 backlog 측정은 `SINGLE_ACTIVE_CONSUMER` queue-kind 처리량을 별도로 기록 |
| 종료 counts 0 및 부하 중 음수 없음 (`COUNTS`) | `StorageConservationPropertiesTest`, `SqliteStorageCountersTest`, 저장소 계약 | 복구 스모크가 재시작 뒤 ready/leased/delayed 수와 완료 원장을 대조 |
| 청크 안 메시지 id 순서 (`CHUNK_ORDER`) | `SmqConformanceTest` FIFO 청크 계약, memory/SQLite 저장소 계약 | RabbitMQ/Kafka 비교 결과는 외부 MQ 지표이며 smq 순서 계약을 대신하지 않는다 |

| 기존 무작위 시나리오 | seeded 검증 경로 | 공개 API 테스트 | 유지되는 계약 검사 |
|---|---|---|---|
| 유실 (LOSS) | `SoakRunner#checkMessageAccounting` | `SoakCliTest#seededSoakRunsAndReportsRepeatableInvariantScenariosThroughThePackagedModule` | `StorageConservationPropertiesTest#commandSequencesPreserveSqliteQueueState` |
| 미발행 메시지 전달 (GHOST_DELIVERY) | `SoakRunner#checkMessageAccounting` | 같은 `SoakCliTest` | `StorageConservationPropertiesTest#pull` |
| 허용 범위를 넘긴 중복 (DUPLICATE_LIMIT) | `SoakRunner#checkDeliveryLimit` | 같은 `SoakCliTest` | `SmqConformanceTest#messagesThatHaveReachedTheMaximumNumberOfDeliveryAttemptsAreMovedToTheDeadLetterQueueWhenTheyAreRetrievedAgainAndTheRetrievalProcessContinuesWithTheNextMessageCheck1` |
| dead letter 이동 | `SoakRunner#checkDeliveryLimit` | 같은 `SoakCliTest` | 같은 `SmqConformanceTest` 시나리오의 이동 헤더 검사 |
| 지연 (DELAY) | `SoakRunner#checkDelayAndCounts` | 같은 `SoakCliTest` | `StorageContractTest#delayedMessageCannotBePulledBeforeDeadline`, `#delayedMessageCanBePulledAtDeadline` |
| 단일 활성 컨슈머 | `SoakRunner#checkSingleActiveConsumer` | 같은 `SoakCliTest` | `StorageContractTest#ifASingleActiveLeasePreventsAFetchTheCompletedDelayAndExpiredLeaseCountsAreMaintainedCheck1` |
| 근사 counts | `SoakRunner#checkDelayAndCounts` | 같은 `SoakCliTest` | `StorageContractTest#recordTheDelayAfterTheFetchIsCompletedAsReadyAndUpdateTheCountCheck1`, ADR-0018 |
| 청크 내 순서 (CHUNK_ORDER) | `SoakRunner#checkMessageAccounting` | 같은 `SoakCliTest` | `SmqConformanceTest#fifoOrderFollowsPublishOrderAcrossBatches` |

무작위 하네스가 제공하던 교차 조합의 결함 탐색은 seeded soak, 결정적 단위·저장소 계약 테스트와 독립 JVM 복구 테스트로 나눠 추적한다. 이 테스트들은 무작위 fuzzing 전체를 완전하게 재현한다고 주장하지 않는다.
