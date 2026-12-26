---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 시간 제한이 있는 close는 남은 핸들러를 인터럽트하고 돌아온다

## Context and Problem Statement

`QueueListener.close()`는 진행 중인 처리와 정산이 모두 끝날 때까지 기다린다. 핸들러 하나가 멈춰 있으면 애플리케이션도 종료하지 못한다. 배포 도구는 보통 정해진 시간이 지나면 프로세스를 강제로 죽인다. 그 전에 끝낼 수 있는 처리는 끝내고 나머지 메시지는 돌려줄 방법이 필요하다.

## Considered Options

* `close(Duration)`이 기다리다가 시간이 지나면 인터럽트하고 `false`를 돌려줌
* 시간이 지나면 인터럽트하지 않고 `false`만 돌려줌
* 시간이 지나면 예외를 던짐

## Decision Outcome

We chose option "`close(Duration)`이 기다리다가 시간이 지나면 인터럽트하고 `false`를 돌려줌", because 인터럽트에 반응하는 핸들러가 메시지를 바로 돌려줄 수 있고, 호출자는 끝나지 않은 처리가 있다는 것을 알 수 있기 때문이다. 시간이 지나는 것은 종료할 때 흔한 일이므로 예외로 알리지 않는다.

모두 끝나면 `true`를 돌려준다. 시간이 지나면 리스 연장을 멈추고, 워커와 콜백 스레드를 인터럽트하고, 더 기다리지 않는다. 0도 쓸 수 있다. 콜백 안에서 부르거나 부른 스레드가 인터럽트됐을 때의 규칙은 `close()`와 같다.

강제로 끝낸 뒤 `listen`과 `listenAsync`에서 실패한 메시지는 지연 없이 NACK한다. `listenChunks`는 실패한 청크를 NACK하지 않으므로 그 메시지는 전처럼 리스가 끝나면 다시 전달된다. `listenAsync`는 stage를 더 기다리지 않고 바로 NACK한다. 아직 시작하지 않은 핸들러는 부르지 않는다. 인터럽트를 무시하는 핸들러의 메시지는 리스가 끝나면 다시 전달된다.

NACK과 그 결과 알림은 강제로 끝낸 뒤에도 일어난다. 콜백 스레드 풀이 멈춘 뒤에 오는 알림은 새 플랫폼 스레드에서 돌린다. 버리면 관찰자가 결과를 모르고, 가상 스레드에서 돌리면 저장소가 멈출 수 있기 때문이다([ADR-0029](0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md)).

### Consequences

* Good, because 핸들러가 멈춰 있어도 애플리케이션이 정해진 시간 안에 종료 절차를 이어 갈 수 있다.
* Good, because `listen`과 `listenAsync`에서 인터럽트에 반응한 핸들러의 메시지는 바로 다시 꺼낼 수 있다.
* Bad, because 메시지를 돌려주는 일은 `false`를 돌려준 뒤에 일어난다. 그 전에 `Smq`를 닫으면 메시지는 리스가 끝나야 다시 전달된다.
* Bad, because 인터럽트를 무시하는 핸들러는 계속 돌고, 그 스레드가 JVM을 살려 둔다.
* Bad, because `listenAsync`의 stage가 계속 도는 동안 같은 메시지가 다시 전달될 수 있다.
* Bad, because `false`를 받은 뒤 `close()`를 부르면 남은 핸들러가 끝날 때까지 기다린다. try-with-resources도 `close()`를 부른다.

### Confirmation

`QueueListenerCloseTest`가 시간 안에 끝날 때와 지날 때의 결과, 동기 핸들러와 비동기 핸들러의 인터럽트와 지연 없는 NACK, 끝나지 않는 stage, 인터럽트를 무시하는 핸들러의 메시지, 쉬는 리스너, 콜백 안의 호출을 확인한다.
