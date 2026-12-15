---
status: accepted
date: 2026-11-30
decision-makers: ppzxc
---

# 저장소 SPI는 큐 연산 단위로 두고 원자성은 저장소가 보장한다

## Context and Problem Statement
여러 저장소가 같은 큐 의미론을 제공하면서도 저장소 고유의 트랜잭션과 락을 활용해야 한다. 코어에는 저장소 독립적인 검증과 대기 로직만 남기고, v1의 SPI는 외부에 공개하지 않는다.

## Considered Options
* 큐 연산 단위 SPI와 저장소별 원자성 보장
* 트랜잭션·행 단위 저수준 SPI와 코어의 공통 큐 의미론 구현

## Decision Outcome

We chose option "큐 연산 단위 SPI와 저장소별 원자성 보장", because 저장소 고유의 원자적 연산을 쓰면서 공통 적합성 테스트로 동작 차이를 막을 수 있기 때문이다.

### Consequences

* Good, because SQLite의 트랜잭션, PostgreSQL의 행 잠금, 인메모리 락을 각 저장소에 맞게 쓸 수 있다.
* Bad, because 큐 의미론을 저장소마다 구현하므로 적합성 테스트가 정확성 보증의 핵심이 된다.
* Bad, because 선택적 `changeHint()`는 거짓 깨움과 누락을 허용하며, 정확성은 `pull`과 폴링이 책임진다.

### Confirmation

`StorageContractLeaseMemoryTest`와 `StorageContractLeaseSqliteTest`가 공통 저장소 계약을, `StorageArchitectureTest`가 의존 방향을, `ModuleDescriptorTest`가 비공개 SPI를 확인한다.

## More Information

`extend`는 저장소가 락 안에서 읽은 시각을 사용한다. 단일 활성 컨슈머 큐에서 락 대기 전에 잰 시각을 쓰면 만료된 리스를 되살릴 수 있으므로 늦은 연장을 `STALE`로 처리하며, `SmqConformanceExtendTest`가 이를 확인한다.
