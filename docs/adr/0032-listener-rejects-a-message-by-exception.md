---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 단건 리스너는 예외로 메시지를 reject한다

## Context and Problem Statement

파싱할 수 없는 메시지처럼 다시 처리해도 소용없는 메시지가 있다. `queue.settle`과 `listenChunks`에서는 reject할 수 있지만, `listen`과 `listenAsync`의 핸들러는 결과를 돌려주지 않으므로 방법이 없었다. 그런 메시지도 최대 전달 횟수를 다 쓸 때까지 재시도했다.

## Considered Options

* 핸들러가 `RejectMessageException`을 던짐
* 핸들러가 처리 결과를 값으로 돌려줌
* 재시도하지 않을 예외 타입을 옵션으로 지정함

## Decision Outcome

We chose option "핸들러가 `RejectMessageException`을 던짐", because 핸들러의 모양을 바꾸지 않고, 실패를 예외로 알리는 지금의 규칙과 같기 때문이다. 처리 결과를 값으로 돌려주면 모든 핸들러가 값을 돌려줘야 한다.

`listen`의 핸들러가 이 예외를 던지거나 `listenAsync`의 stage가 이 예외로 끝나면 리스너는 메시지를 reject한다. `CompletionException`으로 한 번 싸인 예외도 같다. 전달 횟수와 상관없이 바로 dead letter 큐로 간다. `onError`에는 다른 실패처럼 알린다.

큐에 dead letter 큐가 없으면 reject할 수 없다. 리스너는 `NoDeadLetterQueueException`도 `onError`로 알리고, 메시지를 재시도 지연을 붙여 NACK한다. 메시지를 버리지 않고, 리스가 끝날 때까지 잡아 두지도 않는다.

`listenChunks`는 `Settlement`로 reject하므로 바꾸지 않는다.

### Consequences

* Good, because 재시도해도 소용없는 메시지가 바로 dead letter 큐로 가고 뒤의 메시지를 막지 않는다.
* Bad, because dead letter 큐가 없는 큐에서는 이 예외를 던져도 메시지가 계속 재시도된다.

### Confirmation

`QueueListenerRejectTest`가 `listen`과 `listenAsync`에서 메시지가 한 번만 전달되고 dead letter 큐로 가는지, dead letter 큐가 없으면 두 오류를 알리고 지연해 NACK하는지 확인한다.
