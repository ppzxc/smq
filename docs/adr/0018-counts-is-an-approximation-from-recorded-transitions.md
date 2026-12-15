---
status: accepted
date: 2026-11-24
decision-makers: ppzxc
---

# counts()는 기록된 상태 전환을 따라 센 근사값이다

## Context and Problem Statement

`Queue.counts()`는 큐 깊이에 비례하지 않는 비용으로 준비·리스 중·지연됨을 보여 줘야 한다. 리스·지연은 쓰기 없이 시간이 지나 끝나므로 정확한 시각 기준 집계는 행마다 기한을 봐야 한다. 단일 쓰기 락(ADR-0012)에서 깊이 10만 한 번이 38.7ms였고 덮개 인덱스도 O(깊이)였다(#162).

## Considered Options

* 시각 기준 정확한 집계
* 하네스의 호출 빈도 제한
* 상태 전환 메모리 카운터

## Decision Outcome

We chose option "상태 전환 메모리 카운터", because SQS·BullMQ·RabbitMQ·NATS도 같은 근사값을 쓰고 정확한 집계와 호출 제한은 사용자의 락 점유 문제를 남긴다. 큐마다 불변 `QueueCounts`를 `volatile` 참조로 바꾼다. 쓰기 트랜잭션은 변화량을 모아 커밋 직후 쓰기 락 안에서 반영하고 롤백이면 버린다.

시각은 보지 않는다. 만료 리스는 다시 꺼내기 전까지 리스 중으로, 끝난 지연은 승격 전까지 지연됨으로 센다. 열 때는 저장 상태로 세고, 두 큐가 함께 바뀌는 연산은 큐별로 반영해 짧은 어긋남이 보일 수 있다.

### Consequences

* Good, because 읽기는 락 없이 참조 하나를 읽고 메모리는 큐 수에 비례한다.
* Bad, because 정확한 개수가 아니며 커밋 성패를 알 수 없는 실패에서는 DB와 어긋날 수 있다. 다시 열면 저장 상태로 맞춰진다.

### Confirmation

`SqliteStorageCountersTest`가 무작위 연산·재오픈 뒤 개수를 저장 상태 및 시각 기준 집계와 대조한다. `StorageConservationPropertiesTest`는 세 상태 합을, `docs/verification/tla/SqliteLease.tla`는 카운터를 모델링한다. 락 점유 개선은 #162 측정이며 자동 성능 테스트는 없다.

## More Information

도입 배경은 #163, 상태 정의는 `GLOSSARY.md`를 따른다.