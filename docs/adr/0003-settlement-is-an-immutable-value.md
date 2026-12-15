---
status: accepted
date: 2026-10-26
decision-makers: ppzxc
---

# 정산은 불변 값으로 표현하고 청크는 정산 상태를 갖지 않는다

## Context and Problem Statement
청크에서 꺼낸 메시지 일부를 ACK/NACK/reject하고 나머지를 처리해야 한다. 정산 한 번은 저장소 트랜잭션 한 번이어야 하며, 효력 불명 예외 뒤 재시도와 여러 스레드로 청크를 넘기는 사용도 안전해야 한다.

## Considered Options
* 불변 `Settlement` 값과 상태를 갖지 않는 `Chunk`
* 메시지별 정산 상태를 기억하는 변경 가능한 `Chunk` 핸들

## Decision Outcome

We chose option "불변 `Settlement` 값과 상태를 갖지 않는 `Chunk`", because 정산 값 하나를 원자적으로 반영하고 같은 값을 다시 보내 `STALE`로 판정하게 하면 재시도와 스레드 전달이 단순해지기 때문이다.

### Consequences

* Good, because `chunk.ack(id)`도 청크를 바꾸지 않고 새 정산 값을 만들며 저장소 트랜잭션 경계가 드러난다.
* Good, because 반영된 정산의 재시도와 정산된 리스의 연장은 `STALE`이 되어 리스를 되살리지 않는다.
* Bad, because `ackRest()`는 한 정산 값 안에서만 나머지를 계산한다. 나눠 정산한 뒤 호출하면 앞선 메시지가 다시 포함될 수 있다.

### Confirmation

`InMemorySmqSettleTest`·`SqliteSmqSettleTest`가 반복 정산의 `STALE`, 혼합 정산, `ackRest()`를 확인하고, `SmqConformanceExtendTest`가 정산된 리스의 연장도 `STALE`임을 확인한다. 스레드 안전성은 별도 스트레스 테스트가 아니라 불변 구조로 보장한다.
