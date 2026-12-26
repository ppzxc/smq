---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 큐 속성은 alter로만 바꾸고 단일 활성 컨슈머와 순환은 거부한다

## Context and Problem Statement

선언한 큐의 속성은 바꿀 수 없었다. 다른 속성으로 선언하면 `QueueDeclarationConflictException`이다. 운영 중에 최대 전달 횟수를 고치거나 dead letter 큐를 붙이려면 큐를 삭제하고 다시 선언해야 했고, 그러면 메시지를 잃었다.

선언할 때는 dead letter 큐가 먼저 있어야 하므로 순환이 생길 수 없다. 이미 있는 큐의 dead letter 큐를 바꾸면 순환이 생길 수 있다.

## Considered Options

* `alter`로 최대 전달 횟수와 dead letter 큐만 바꿈
* `alter`로 모든 속성을 바꿈
* `declare`가 다른 속성을 받으면 덮어씀

## Decision Outcome

We chose option "`alter`로 최대 전달 횟수와 dead letter 큐만 바꿈", because 이 둘은 꺼내거나 정산할 때마다 읽으므로 메시지와 리스를 그대로 두고 바꿀 수 있기 때문이다. 단일 활성 컨슈머를 켜는 순간에는 이미 여러 청크가 리스 중일 수 있어 "한 번에 하나의 청크"라는 약속을 지키지 못한다. `declare`가 덮어쓰면 설정이 다른 두 코드가 서로의 속성을 말없이 바꾼다.

`Smq.alter(name, options)`는 확인과 변경을 연산 하나로 한다.

* 큐나 dead letter 큐가 없으면 `QueueNotFoundException`이다.
* 단일 활성 컨슈머를 바꾸거나 dead letter 큐가 순환하면 `IllegalArgumentException`이다. 순환은 길이와 상관없이 거부한다.
* 새 속성은 다음 꺼내기와 정산부터 적용된다. 이미 연 핸들로 하는 연산도 같다. 그 핸들의 `options()`는 열 때의 값을 보여 준다.
* 속성을 바꾼 뒤 기다리는 꺼내기를 깨운다.

### Consequences

* Good, because 메시지를 잃지 않고 운영 중에 한도와 dead letter 큐를 고친다.
* Bad, because 애플리케이션이 시작할 때 옛 속성으로 선언하면 충돌한다. 속성을 바꾸면 선언도 함께 고쳐야 한다.
* Bad, because 한도를 낮추면 전달 횟수가 새 한도보다 큰 메시지가 있을 수 있다. 그 메시지는 더 전달되지 않고 다음 꺼내기에서 dead letter 큐로 옮겨진다. 지연된 메시지는 지연이 끝난 뒤에 옮겨지고, 그때까지 단일 활성 컨슈머 큐를 막는다.
* Bad, because 이미 도는 리스너는 재시도 지연을 정할 때 시작할 때의 최대 전달 횟수를 쓴다(ADR-0030). 한도를 낮추면 마지막 전달 뒤에도 지연이 붙고, 높이면 옛 한도에서 한 번 지연 없이 재시도한다. 리스너를 다시 시작하면 맞는다.

### Confirmation

`SmqConformanceQueueAlterTest`가 두 저장소에서 새 속성의 적용, 메시지와 리스의 보존, 순환과 단일 활성 컨슈머 변경의 거부를 확인한다. `SqliteSmqTest`가 다시 연 뒤에도 속성이 남는지 확인한다. `alter`는 `docs/verification/tla/SqliteLease.tla`의 범위 밖이다.
