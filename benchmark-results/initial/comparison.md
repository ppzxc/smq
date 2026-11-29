# 단일 노드 초기 비교 결과 (#258)

첫 기준 장비 비교는 `ns0270.nanoit.kr`에서 같은 XFS 저장소와 로컬 Docker로 순차 실행했다. 결과 원시 JSON과 backlog 개별 표본을 이 디렉터리에 보존했다. 이 비교는 단일 노드 성능·재시작 관측이며, 제품별 완료 의미가 달라 하나의 처리량 숫자로 제품 순위를 매기지 않는다.

## 실행 조건

- 장비: Rocky Linux 9.9, kernel `5.14.0-741.22.1.el9_9.x86_64`, 24 CPU, OpenJDK `25.0.5+9-LTS`, XFS.
- 엔진 비교: smq source revision `12ffb7584e19493de6aca34fdf62b5715dcc92a6`; 각 엔진/설정에서 10,000건, 워밍업 1,000건, 반복 3회, payload 256B, 발행 batch 100건. 결과 표의 중앙값은 두 순서의 여섯 반복에서 계산했다.
- 교차 순서: 1차 `smq → RabbitMQ → Kafka`, 2차 `Kafka → RabbitMQ → smq`. 각 반복은 새 실행 디렉터리·저장소 또는 브로커를 사용했다.
- 구·신 하네스 반복은 게이트 수정 및 baseline 생성 전후라 revision이 서로 다르다. 각 보고서에 기록된 SHA를 보존했다. 구 하네스 Java 소스는 두 구 반복 사이에서, 새 측정 Java 소스는 두 새 반복 사이에서 변경되지 않았다. 엔진 간 두 순서는 모두 같은 revision에서 측정했다.
- RabbitMQ: server `4.4.1` (`rabbitmq:4.4.1-management`), official client `5.36.0`; durable classic 또는 durable 단일 멤버 quorum, persistent delivery, mandatory publish와 publisher confirm.
- Kafka: server/client `4.4.0`, replication factor 1, `min.insync.replicas=1`, producer `acks=all`; topic 기본 flush 설정 또는 `flush.messages=1`.

## 완료 기준

| 엔진 | 발행 완료 | 정산 완료로 측정한 것 | 해석 한계 |
|---|---|---|---|
| smq | `queue.publish` 성공 반환 | `queue.settle` 결과가 모두 성공 | 처리량은 publish, pull, settle을 차례로 끝낸 전체 구간이다. |
| RabbitMQ | 라우팅 오류가 없고 publisher confirm을 받은 발행 | consumer `basic.ack` 전송과 ACK 뒤 관측한 ready 수 | consumer ACK 자체에는 publisher confirm이 없다. 측정 처리량은 publish부터 ACK 전송까지이며 ACK 적용은 재시작 후 재전달 관측으로 확인한다. |
| Kafka | `acks=all` producer 성공 응답 | consumer-group `commitSync` 응답과 committed offset | 발행률과 정산률은 별도 구간이다. `UNKNOWN` 요청은 응답을 받지 못한 요청이며 성공/실패 어느 쪽으로도 단정하지 않는다. |

아래 latency 칸은 각 반복에서 계산된 p99의 중앙값이며 단위는 ms다. 처리량 단위는 messages/s다.

### smq 공개 API

| 내구성 | 모드 | 전체 처리량 | 발행 p99 | 정산 p99 |
|---|---|---:|---:|---:|
| `PROCESS_CRASH` | 단건 | 5,023 | 0.280 | 2.956 |
| `PROCESS_CRASH` | batch 100 | 19,332 | 3.733 | 2.181 |
| `POWER_LOSS` | 단건 | 2,758 | 0.618 | 2.615 |
| `POWER_LOSS` | batch 100 | 11,993 | 4.348 | 2.872 |

### RabbitMQ

| Queue | 모드 | 전체 처리량 | 발행 p99 | ACK 전송 p99 |
|---|---|---:|---:|---:|
| durable classic | 단건 | 879 | 1.124 | 0.139 |
| durable classic | batch 100 | 2,476 | 9.380 | 0.073 |
| single-member quorum | 단건 | 484 | 1.384 | 0.083 |
| single-member quorum | batch 100 | 922 | 9.310 | 0.081 |

### Kafka

| Topic flush | 모드 | 발행률 | 정산률 | 발행 p99 | 전달 p99 | commit p99 |
|---|---|---:|---:|---:|---:|---:|
| 기본값 | 단건 | 2,447 | 1,937 | 0.984 | 5,164 | 0.732 |
| 기본값 | batch 100 | 87,044 | 16,239 | 1.929 | 150 | 0.857 |
| `flush.messages=1` | 단건 | 1,044 | 1,872 | 1.300 | 9,566 | 0.811 |
| `flush.messages=1` | batch 100 | 32,339 | 16,627 | 3.756 | 334 | 0.933 |

Kafka 수치는 수정된 발행 윈도 지연 측정의 3회 재측정 중앙값이다. Kafka 발행 p99는 단건에서는 메시지 1건, batch 100에서는 윈도 전체가 확인될 때까지의 시간을 표본 하나로 계산한다. 세 제품 간 처리량과 완료 조건의 차이는 그대로 고려해야 한다. Kafka 전달 p99는 발행 완료 뒤 별도로 consume하는 구간의 메시지 대기 시간을 포함한다. smq와 RabbitMQ는 발행 윈도마다 전달·정산을 진행한다. 특히 Kafka producer 발행률과 commit 정산률은 독립 지표로 읽는다. 새 원시 결과는 [Kafka round 3](kafka-round-3.json), 실행 revision과 장비 정보는 [측정 manifest](kafka-round-3-manifest.json)에 있다.

## 기존 기준선과 새 게이트

- 기존 고정 benchmark는 1차와 2차 모두 43개 판정을 통과했다. 결과: [legacy round 1](legacy-benchmark-round-1.json), [legacy round 2](legacy-benchmark-round-2.json), [round 1 로그](legacy-benchmark-round-1.log).
- 최초 새 기준선은 [반복 표본 보고서](new-backlog-round-1/backlog-report.json)로 만들었다. 이 보고서의 source revision `0db7e18`은 feature branch여서 승인된 릴리스나 녹색 main 기준선이 아니다. 48개 표본과 개별 표본 파일은 `new-backlog-round-1/`에 있다.
- 다음 새 backlog 반복은 그 임시 기준에 대한 이전 점수 방식에서 22개 통과·26개 미달을 기록했다. [round 2 보고서](new-backlog-round-2/backlog-report.json), [게이트 출력](new-backlog-round-2/new-backlog-round-2-check.txt). 이 결과는 회귀 판정이 아니다.
- 기존 하네스를 제거하기 전 실행은 39개 통과·9개 미달, 제거 후 실행은 33개 통과·15개 미달을 기록했다. [사전 삭제 보고서](pre-delete-release-gate/backlog-report.json), [사전 삭제 게이트 출력](pre-delete-release-gate/pre-delete-gate-check.txt), [사후 삭제 보고서](post-removal-release-gate/backlog-report.json), [사후 삭제 로그](post-removal-release-gate/release-gate-post-removal.log), [사후 삭제 게이트 출력](post-removal-release-gate/check-committed-output.txt). 이 수치는 같은 임시 기준에 대한 과거 구현의 판정 출력이다.
- source revision `1575da2dafe4628bdb7165005727ea9968591341` 실행은 48/48 표본을 만들었다. 과거 점수 로직은 44개 통과·4개 미달을 출력했다: `PROCESS_CRASH/DEFAULT/EMPTY` 발행 처리량(14,760 대 임시 하한 16,936), `PROCESS_CRASH/DEFAULT` 깊이 비율(65.0% 대 임시 하한 70%), `PROCESS_CRASH/MAX_DELIVERIES/EMPTY` 발행 처리량(14,250 대 임시 하한 16,360), `PROCESS_CRASH/SINGLE_ACTIVE_CONSUMER/BACKLOG` 발행 처리량(15,780 대 임시 하한 17,264). [48개 표본 보고서](post-final-release-gate/backlog-report.json), [과거 판정 출력](post-final-release-gate/check-committed-output.txt), [릴리스 입력 보고서](../release-report.json). 이 네 건은 임시 기준과 승인되지 않은 기준선에 대한 정보이며, 릴리스 실패나 성능 미달의 확정 판정이 아니다.
- 승인된 마지막 릴리스 태그 `0.0.1` (`9fd304390bf580cb31ff6d33a37e54f4a52ad33b`)를 지정 장비에서 따로 측정해 [48개 원시 표본](approved-release-0.0.1-tag-9fd3043/)을 보존했다. 이 데이터로 [release-baseline.json](../../smoke-harness/release-baseline.json)을 만들었지만, 기준선 승격은 보고서 검토 전이라 provisional이다. 보고서의 과거 `productVersion` 필드가 `unknown`이어서 tag와 빌드 산출물 이름을 버전 근거로 기록했다.
- 후보 revision `1575da2`와 `0.0.1` 사이의 [과거 분석](approved-release-0.0.1-tag-9fd3043/historical-screen-analysis.json)은 두 보고서가 별도 시간에 실행되어 reference/candidate 교차 순서를 보장하지 못했으므로 `NOT_A_VALID_SCREEN`으로 기록한다. 그 분석은 통계 결과나 확인 대상 선정에 사용하지 않는다. 현재 코드는 `run-paired-release-suite.sh`로 쌍을 교차 수집하고 원시 표본에 manifest를 남긴다.

기존 benchmark의 절대 처리량 floor, 70% backlog 비율, p99 목표와 무작위 검증의 대응 근거는 [전환표](../../docs/benchmark-transition.md)에 있다. 새 backlog 표본에서는 100만 건 큐가 측정 중 새 발행분까지 따라잡지 못하는 경우가 있어 p99가 `null`일 수 있다. 승인된 기준선과 변동 검증을 갖추기 전까지 성능 수치는 보고 전용이다. 대표 워크로드 절대 목표도 아직 정의되지 않았다.

## 내구성 관측과 범위

- RabbitMQ 두 queue 모두 확인 발행 뒤 복구, 미정산 전달 재전달, 요청 중단의 `UNKNOWN`을 두 번의 비교에서 기록했다. [round 1 복구](rabbit-recovery-round-1.json), [round 2 복구](rabbit-recovery-round-2.json).
- Kafka는 기본 flush와 `flush.messages=1` 각각에서 확인 발행 복구, offset commit 복구, commit 전 재전달, 요청 진행 중 `UNKNOWN`을 관측했다. 두 보고서 모두 `unknownRequests: 2`다. [round 1](kafka-round-1.json), [round 2](kafka-round-2.json).
- Kafka 복구 보고서의 `key` 값은 관측을 연결하는 테스트 메시지 UUID다. Gitleaks의 `generic-api-key`가 이를 오탐해 두 보고서의 정확한 finding fingerprint만 저장소 루트 `.gitleaksignore`에 등록했다.
- Rabbit quorum에는 멤버가 하나뿐이고 Kafka replication factor가 1이다. 이 실험은 노드 장애 허용성이나 quorum failover를 검증하지 않는다.
- `POWER_LOSS` 비교는 SQLite 동기화 설정과 모의 저장소 스냅샷 검증을 다룬다. 실제 물리 전원 차단은 수행하지 않았다.

## 원시 산출물

각 엔진의 완전한 JSON 보고서와 실행 로그, 기존·새 benchmark 보고서, gate 표본을 이 디렉터리에서 찾을 수 있다. 재현 명령은 각 JSON의 `reproduction` 필드에 들어 있다. 임시 성능 한계는 report-only이므로 과거의 PASS/FAIL 개수는 현재 릴리스 판정이 아니다. 실제 통계 실행은 교차 수집 manifest와 paired raw samples를 함께 확인한다.

보존한 historical artifacts의 workspace 경로는 checkout 기준 상대경로로 정규화했다. 호스트, OS, Java 버전, 파일시스템 기록은 그대로 유지했다.
