---
status: accepted
date: 2026-12-25
decision-makers: ppzxc
---

# 함께 기다리는 연산은 커밋 하나를 나눠 쓴다

## Context and Problem Statement

발행·꺼내기·정산은 저마다 트랜잭션 하나였고, 공정하지 않은 자바 lock 하나를 두고 다퉜다. 그래서 발행 스레드가 저장소를 포화시키면 꺼내기가 lock을 얻지 못했다. 발행 스레드 64개가 도는 동안 `wait` 500ms로 20번 꺼내면 메시지가 쌓여 있어도 20번 모두 빈 청크였다(512B, `synchronous=NORMAL`). 동시 호출자가 많아도 나가는 양(OUT)이 들어오는 양(IN)을 따라가야 하고, 커밋 비용도 호출자끼리 나눠야 한다.

## Considered Options

* 기다리는 연산을 한 트랜잭션에 모으고 발행을 뒤에 돌림
* 공정한 lock
* 도착한 순서대로 도는 줄 하나에서 모음
* 쓰기 전용 스레드

## Decision Outcome

We chose option "기다리는 연산을 한 트랜잭션에 모으고 발행을 뒤에 돌림", because 발행이 포화해도 꺼내기와 정산이 다음 커밋에 실리고 스레드를 새로 두지 않기 때문이다.

lock을 얻은 호출자가 기다리는 연산을 대신 돌리고 한 번 커밋한다. 발행이 아닌 연산을 20ms까지 먼저 돌리고, 이어서 발행을 5ms 동안 돌린다. 연산이 끝없이 들어와도 이 한도에서 커밋한다. 더 모으려고 일부러 기다리지는 않는다. 첫 연산이 실패해 발행이 돌지 못했으면 다음 트랜잭션은 발행부터 돌린다. 스냅샷과 닫기는 같은 줄에 서지만 트랜잭션 밖에서 혼자 돈다.

둘째 연산부터는 저마다 savepoint 안에서 돌므로 실패한 연산만 되돌리고 그 호출자만 실패한다. 결과와 개수는 커밋한 뒤에만 호출자에게 보인다. 커밋이 실패하면 앞서 스스로 실패한 연산도 저장소 오류를 받는다. 그 실패는 저장되지 않은 데이터를 보고 난 것일 수 있기 때문이다.

`wait`는 연산이 돌기 시작할 때까지의 대기를 한정한다. 그 전에 시간이 다하거나 인터럽트되면 연산을 취소한다. `wait`가 있는 호출자는 lock을 얻으면 자기 연산부터 돌리고, 발행이나 스냅샷의 차례면 lock을 얻지 않는다. 남의 긴 연산을 대신 돌리다 `wait`를 넘기지 않기 위해서다. 이미 돌기 시작한 꺼내기는 커밋까지 기다려 결과를 돌려주고 인터럽트 표시를 남긴다.

꺼내기 앞의 `anyReady` 확인은 없앤다. 빈 꺼내기는 쓰기 트랜잭션을 열지만 WAL에 쓰는 것이 없다.

### Consequences

* Good, because 프로토타입에서 발행 스레드 64개가 100건씩 발행할 때 IN 31,199/s, OUT 31,149/s였다.
* Bad, because `COMMIT`에서 난 저장소 오류와, 디스크가 가득 찼을 때처럼 SQLite가 트랜잭션을 스스로 되돌리는 오류는 함께 실린 모든 연산을 실패시킨다. 이때 저장된 것은 없다. 호출자는 저마다 `SmqStorageException`을 받고 원인은 같다.
* Bad, because 연산과 `InstantSource` 호출이 다른 호출자의 스레드에서 돌 수 있고, 연산이 던진 예외의 스택은 그 스레드의 것이다.
* Bad, because `InstantSource`가 같은 `Smq`를 다시 부르면 읽기만 할 수 있고 쓰기는 실패한다. 이전에도 쓰기는 실패했다.
* Bad, because 돌기 시작한 꺼내기는 함께 실린 연산이 끝날 때까지 `wait`를 넘길 수 있다.
* Bad, because 혼자 차례로 호출하면 나눌 커밋이 없어 얻는 것이 없다.

### Confirmation

`TransactionExecutorGroupTest`가 커밋 공유, 실행 순서, 실패 격리, 취소를 확인한다. `SqliteStorageGroupCommitTest`가 발행 포화 중 꺼내기·스냅샷·닫기, 다시 연 뒤의 내구성, 유실과 중복을 확인한다. `SqliteStorageTest`가 빈 꺼내기 뒤의 WAL 크기를 확인한다. 처리량은 자동으로 시험하지 않는다.

## More Information

아래 수치는 4코어 공유 호스트에서 512B 메시지로 4초씩 한 번만 잰 값이다. 따로 적지 않으면 `synchronous=NORMAL`이다.

* 공정한 lock: IN 4,137/s, OUT 2,025/s였다. `synchronous=FULL`에서 발행 스레드가 256개면 OUT이 0/s였다. 꺼내기가 발행과 같은 차례를 기다리고 커밋도 나누지 못한다.
* 줄 하나: 발행 스레드 64개가 100건씩 발행할 때 IN 43,499/s, OUT 4,875/s였다. IN은 가장 높지만 꺼내기가 밀린 발행 뒤에 선다.
* 쓰기 전용 스레드: 재지 않았다. 스레드와 넘겨주는 비용이 늘고 부하가 낮을 때 얻는 것이 없다.

이 결정은 그룹 커밋을 범위 밖에 둔 [ADR-0007](0007-single-chunk-throughput-via-statement-cache.md)의 판단을 대체하고, [ADR-0016](0016-pull-wait-bounds-the-java-lock-wait.md)이 한정한 lock 대기를 차례 대기로 바꾼다. 연결 하나와 lock 하나는 [ADR-0012](0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)를 따른다.
