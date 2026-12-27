---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 리스너의 재시도 지연은 전달할 때마다 두 배로 늘어난다

## Context and Problem Statement

`listen`과 `listenAsync`는 핸들러가 실패한 메시지를 NACK한다. 기본 재시도 지연은 0이었다. 지연 없이 NACK한 메시지는 큐의 맨 앞으로 간다. 전달 횟수도 기본으로 제한하지 않는다([ADR-0001](0001-no-default-delivery-limit.md)). 그래서 기본값으로 시작한 리스너는 계속 실패하는 메시지 하나를 쉬지 않고 다시 처리했고, 뒤의 메시지는 처리되지 않았다.

## Considered Options

* 전달 횟수에 따라 두 배로 늘고 최대 재시도 지연에서 멈춤
* 0보다 큰 고정 지연
* 지연 함수를 사용자에게 받음

## Decision Outcome

We chose option "전달 횟수에 따라 두 배로 늘고 최대 재시도 지연에서 멈춤", because 잠깐의 실패는 곧 다시 시도하고, 계속 실패하는 메시지는 드물게 시도할 수 있기 때문이다. 고정 지연으로는 둘 중 하나만 된다. 지연 함수는 아직 필요한 사람이 없다.

핸들러가 실패하면 `min(retryDelay × 2^(전달 횟수 - 1), maxRetryDelay)`만큼 지연해 NACK한다. 전달 횟수는 큐에 남으므로 리스너를 다시 시작해도 지연이 이어진다. `ListenerOptions.defaults()`는 1초에서 시작해 5분에서 멈춘다. `maxRetryDelay`가 없는 생성자는 고정 지연을 뜻한다. 0은 그대로 0이다.

리스너가 멈추거나 워커가 인터럽트되어 돌려주는 메시지는 실패한 것이 아니므로 지연 없이 NACK한다.

최대 전달 횟수를 다 쓴 메시지도 지연 없이 NACK한다. 다시 시도하지 않으므로 기다릴 이유가 없고, 다음 꺼내기에서 바로 dead letter 큐로 옮겨진다. 한도는 리스너를 시작한 핸들의 `options()`에서 읽는다.

보통 큐에서는 뒤의 메시지가 지연된 메시지를 앞지른다. 단일 활성 컨슈머 큐에서는 지연이 끝날 때까지 뒤의 메시지가 기다린다. 순서를 지키는 것이 그 큐의 목적이므로 바꾸지 않는다.

### Consequences

* Good, because 기본값으로 시작한 리스너가 계속 실패하는 메시지 하나 때문에 멈추지 않는다.
* Good, because 외부 시스템이 멈춘 동안 다시 시도하는 횟수가 줄어든다.
* Bad, because 원인을 고친 뒤에도 메시지가 최대 5분 동안 지연될 수 있다.
* Bad, because 단일 활성 컨슈머 큐에서는 계속 실패하는 메시지가 뒤의 메시지를 계속 막는다. 이런 큐에는 최대 전달 횟수와 dead letter 큐를 지정한다.

### Confirmation

`QueueListenerRetryDelayTest`가 기본값에서 계속 실패하는 메시지 뒤의 메시지가 처리되는지, 전달마다 지연이 두 배로 늘고 최대에서 멈추는지, 오버플로가 없는지, 0이 그대로인지, 마지막 전달이 지연되지 않는지 확인한다. `QueueListenerSharedPullTest`가 멈춤과 인터럽트로 돌려준 메시지를 바로 다시 꺼낼 수 있는지 확인한다.
