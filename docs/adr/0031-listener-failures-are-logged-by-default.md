---
status: accepted
date: 2026-12-27
decision-makers: ppzxc
---

# 리스너의 실패는 기본으로 로그에 남긴다

## Context and Problem Statement

리스너의 기본 결과 관찰자는 실패를 모두 무시했다. 핸들러가 계속 실패해도, 큐가 삭제되어 워커가 끝나도 애플리케이션에 아무 흔적이 없었다. 관찰자를 넣어도 `onError(Throwable)`은 어느 큐의 어느 메시지가 실패했는지 알려 주지 않았다. 반대로 `Smq`를 닫는 정상 종료는 워커마다 오류로 알렸다.

## Considered Options

* 기본 관찰자가 로그를 쓰고, 예상하지 못한 워커의 끝은 관찰자와 상관없이 로그에 씀
* 관찰자를 반드시 지정하게 함
* 지금처럼 무시하고 문서로만 알림

## Decision Outcome

We chose option "기본 관찰자가 로그를 쓰고, 예상하지 못한 워커의 끝은 관찰자와 상관없이 로그에 씀", because 설정하지 않은 사용자도 실패를 볼 수 있고, 소비가 멈추는 일은 숨길 수 없기 때문이다.

`onError`는 큐 이름, 메시지 id 목록, 예외를 받는다. 꺼내기 실패처럼 관련 메시지가 없으면 목록이 비어 있다. `ListenerObserver.logging()`은 이 값을 `System.Logger`에 WARNING으로 쓴다. `ListenerOptions.defaults()`와 인자가 3개인 생성자가 이 관찰자를 쓴다. 실패를 무시하려면 `ListenerObserver.ignoring()`을 지정한다.

`Smq`를 닫아서 끝난 워커는 정상이다. 관찰자에 알리지 않고 로그도 쓰지 않는다. 그때 처리 중이던 메시지를 정산하지 못하면 다시 전달되므로 그 실패는 `onError`로 알린다. 큐 삭제, 예상하지 못한 예외, `Error`, 인터럽트로 끝난 워커는 ERROR 로그를 한 번 쓴다.

### Consequences

* Good, because 기본값에서도 실패한 메시지와 끝난 워커를 로그로 찾을 수 있다.
* Bad, because 메시지가 많이 실패하면 실패마다 스택 트레이스가 있는 WARNING이 남는다.
* Bad, because 큐를 삭제하면 워커마다 ERROR 로그가 하나씩 남는다.
* Bad, because `onError`를 구현한 코드를 고쳐야 한다. 리스너는 아직 배포한 적이 없다.

### Confirmation

`QueueListenerFailureTest`가 기본 로그의 큐 이름과 메시지 id, 관찰자가 받는 값, `Smq`를 닫을 때 로그가 없는지, 워커가 예상하지 못하게 끝날 때 ERROR 로그가 한 번 남는지 확인한다.
