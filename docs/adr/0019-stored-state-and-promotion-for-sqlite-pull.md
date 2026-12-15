---
status: accepted
date: 2026-11-24
decision-makers: ppzxc
---

# SQLite 꺼내기는 저장된 상태와 승격을 쓴다

## Context and Problem Statement

버전 1의 꺼내기는 최대 전달 횟수·살아 있는 리스 확인과 앞쪽 리스 중·지연됨 건너뛰기에서 큐 깊이만큼 행을 읽었다. 시간 조건을 행마다 검사하지 않으면서 준비된 메시지를 원래 id 자리에서 골라야 했다(#166, #168).

## Considered Options

* 저장 상태와 승격
* 시각 열 통합
* 메모리 카운터
* 승격 시 토큰 삭제
* 승격 상한

## Decision Outcome

We chose option "저장 상태와 승격", because 시각 열 통합은 준비 행 전체 정렬을, 메모리 카운터는 마지막 전달 중 스캔을 피하지 못한다. 토큰 삭제는 늦은 정산을 무효화하고 승격 상한은 FIFO를 깬다.

버전 2에서 저장된 준비는 `lease_deadline`과 `available_at`이 모두 NULL인 행이다. 꺼내기는 만료 리스 기한과 끝난 지연 시각을 NULL로 바꿔 승격한 뒤 준비 행을 id 순으로 고른다. 단일 활성 컨슈머 큐에 활성 리스가 있으면 승격 전에 빈 결과를 돌려준다. 승격은 무제한이고 토큰은 남긴다. 최대 전달 횟수에 도달한(`delivery_count >= limit`) 준비 행은 다음 꺼내기에서 dead letter 큐로 옮긴다. 이동은 꺼내기 한 번에 최대 100건이며, 나머지 행은 원본 큐에 남아 이후 꺼내기에서 처리된다. 상태별 부분 인덱스로 준비 선택·승격·재전달을 처리하고 `counts()`는 ADR-0018을 따른다.

버전 1은 ADR-0015의 열기 트랜잭션에서 인덱스를 만들어 버전 2로 올리고, 기존 버전 2도 지연 id 인덱스를 보강한다.

### Consequences

* Good, because 적체 20만 조건의 pull+ack가 두 자릿수 건/초에서 1만 건/초대로 개선됐다.
* Bad, because 대량 승격·인덱스 쓰기와 열 때 인덱스 생성 비용이 들고 올린 파일은 옛 라이브러리가 열 수 없다. 일부 얕은 조건은 약 10% 후퇴했다.

### Confirmation

`SqliteSchemaTest`가 버전 1 승격·재오픈·비호환 파일을, `SchemaV1SampleTest`가 승격 표본을, `SqliteStorageCountersTest`가 지연 승격을 검증한다. `docs/verification/tla/SqliteLease.tla`가 pull·승격·정산·연장·카운터를 모델 검사한다.

## More Information

측정과 프로토타입은 #166·#168에 있고 전체 벤치 기준선 재측정은 #177에서 한다. WSL2 P0 저하 원인은 확정하지 못했다.