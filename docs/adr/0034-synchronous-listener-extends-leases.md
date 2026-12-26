---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# listen도 핸들러가 도는 동안 리스를 연장한다

## Context and Problem Statement

`listenAsync`만 처리 중에 리스를 연장했다. `listen`의 핸들러가 기본 리스 30초보다 오래 걸리면 리스가 끝나고, 같은 리스너의 다른 워커나 다른 컨슈머가 같은 메시지를 동시에 처리했다. 먼저 끝난 핸들러의 ACK는 `STALE`이 됐다. 사용자가 가장 오래 걸리는 처리 시간을 미리 알고 리스를 정해야 이 일을 막을 수 있었다.

## Considered Options

* `listen`도 `listenAsync`와 같은 방법으로 항상 연장함
* 연장할지 고르는 옵션을 둠
* 지금처럼 처리 시간보다 긴 리스를 지정하게 함

## Decision Outcome

We chose option "`listen`도 `listenAsync`와 같은 방법으로 항상 연장함", because 처리 시간을 미리 몰라도 중복 처리를 막고, 끌 이유가 있는 사용자가 아직 없기 때문이다. 리스를 길게 잡으면 프로세스가 죽었을 때 메시지를 늦게 다시 받는다.

연장하는 방법은 [ADR-0029](0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md)와 같다. 리스 길이의 절반마다 플랫폼 스레드 하나가 때를 알리고, 연장은 메시지마다 가상 스레드 하나가 한다. 연장 결과를 받는 관찰자는 `listen`에서도 플랫폼 스레드에서 돈다. 핸들러가 끝나면 연장을 먼저 멈추고 정산한다. 연장 결과가 `STALE`이거나 `Smq`가 닫혔으면 한 번 알리고 더 연장하지 않는다. `close(Duration)`이 강제로 끝내면 연장도 멈춘다([ADR-0033](0033-listener-close-with-timeout-interrupts-handlers.md)).

`listenChunks`는 연장하지 않는다. 청크 핸들러는 메시지 일부만 정산할 수 있고, 필요하면 `queue.extend`를 직접 부를 수 있다.

### Consequences

* Good, because 핸들러가 리스보다 오래 걸려도 메시지를 한 번만 처리한다. 리스를 짧게 잡아도 되므로 프로세스가 죽은 뒤 메시지를 빨리 다시 받는다.
* Bad, because 끝나지 않는 핸들러는 리스너나 프로세스가 끝날 때까지 메시지를 잡는다. 전에는 리스가 끝나면 다시 전달됐다. 단일 활성 컨슈머 큐에서는 큐 전체가 멈춘다. 이런 메시지는 최대 전달 횟수에 이르지 않으므로 dead letter 큐로 가지도 않는다.
* Bad, because `listen`의 `onOutcomes`가 연장 결과도 받는다. 핸들러가 도는 동안 다른 스레드에서 부르므로 관찰자는 스레드에 안전해야 한다.
* Bad, because 애플리케이션의 다른 코드가 운반 스레드를 모두 잡고 있는 동안 `listen`의 연장도 멈춘다. 리스가 끝나면 메시지가 다시 전달될 수 있다. 그때 돌던 연장이 있으면 핸들러가 끝나도 정산이 그 연장을 기다린다. 리스가 처리 시간의 두 배보다 길면 연장이 시작되지 않으므로 이 일이 없다.

### Confirmation

`QueueListenerLeaseTest`가 핸들러가 리스의 네 배보다 오래 돌아도 메시지가 한 번만 전달되는지, 연장 결과를 받는 관찰자가 플랫폼 스레드에서 도는지 확인한다. 리스를 잃거나 `Smq`가 닫힌 뒤와 정산한 뒤에 더 연장하지 않는지도 확인한다. `QueueListenerCloseTest`가 강제로 끝낸 뒤 연장이 멈추고 메시지가 다시 전달되는지 확인한다.
