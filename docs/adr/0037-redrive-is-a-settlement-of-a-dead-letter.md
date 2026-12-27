---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 재투입은 dead letter 큐에서 꺼낸 메시지의 정산이다

## Context and Problem Statement

원인을 고친 뒤 dead letter 큐의 메시지를 원래 큐에서 다시 처리하려면, 애플리케이션이 그 메시지를 원래 큐에 발행하고 dead letter 큐에서 ACK해야 했다. 두 연산 사이에 프로세스가 죽으면 메시지가 두 큐에 모두 남는다. 순서를 바꾸면 메시지를 잃는다. `smq-` 헤더도 애플리케이션이 직접 지워야 했다.

## Considered Options

* 정산의 처리 결과 하나로 둠
* 큐를 통째로 옮기는 연산을 둠
* 애플리케이션이 발행하고 ACK함

## Decision Outcome

We chose option "정산의 처리 결과 하나로 둠", because 옮기기가 정산 트랜잭션 하나로 끝나고, 어떤 메시지를 재투입할지 메시지를 본 뒤에 고를 수 있기 때문이다. 큐를 통째로 옮기는 연산은 원인을 고치지 않은 메시지까지 옮긴다. 모두 옮기려면 꺼내기와 재투입을 반복하면 된다.

* `Settlement.Builder.redrive(id)`는 메시지를 dead letter 큐에서 지우고 `smq-original-queue` 헤더가 가리키는 큐에 새 메시지로 넣는다. 메시지 id, 전달 횟수, 발행 시각이 새로 시작된다. dead letter 이동 때 붙은 헤더 다섯 개는 지우고 나머지는 둔다.
* 헤더가 없거나 값이 큐 이름이 될 수 없으면 `IllegalArgumentException`이다. 정산을 만들 때 알 수 있으므로 빌더가 거부한다. 헤더 이름은 발행할 때 막지 않으므로, 애플리케이션이 이 헤더를 직접 붙여 발행한 메시지는 그 큐로 옮겨진다.
* 원래 큐가 없으면 `QueueNotFoundException`이고 정산 전체가 반영되지 않는다. dead letter 큐가 없는 큐의 reject와 같다. 리스를 잃은 메시지는 원래 큐가 없어도 `STALE`이다.
* 재투입한 뒤 원래 큐에서 기다리는 꺼내기를 깨운다.

### Consequences

* Good, because 프로세스가 언제 죽어도 메시지는 두 큐 가운데 하나에만 있다.
* Bad, because 원래 순서로 돌아가지 않는다. 단일 활성 컨슈머 큐에서도 맨 뒤에 들어간다.
* Bad, because dead letter 큐를 여러 번 거친 메시지는 바로 앞의 큐로만 돌아간다. 헤더는 마지막 이동만 기록한다.

### Confirmation

`SmqConformanceRedriveTest`가 두 저장소에서 옮긴 결과, 거부, 정산 전체의 취소, `STALE`을 확인한다. `StorageContractDeadLetterTest`가 깨울 큐를 확인한다. `docs/verification/tla/SqliteLease.tla`의 `Redrive`가 메시지를 잃거나 두 번 넣지 않는지, 개수가 맞는지 확인한다.
