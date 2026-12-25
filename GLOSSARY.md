# smq

애플리케이션 프로세스 안에서 동작하는 내구성 메시지 큐. 메시지를 청크 단위로 꺼내 ACK/NACK하고, 실패한 메시지는 재시도한다.

## Language

### 큐와 메시지

**저장소(Storage)**:
큐와 메시지를 보관하고 큐 연산 하나하나가 전부 반영되거나 하나도 반영되지 않도록 책임지는 교체 가능한 구성 요소. SQLite, 인메모리 등이 있다.
_Avoid_: 백엔드, 드라이버, repository

**락 파일(Lock file)**:
SQLite 저장소가 열려 있는 동안 DB 옆(`<DB 파일명>.lock`)에서 OS 배타 락을 쥐어 한 JVM만 파일을 열게 하는 파일. 존재가 아니라 OS 락으로 판단하므로 닫은 뒤에 남아 있어도 된다. 이미 쥐고 있으면 `StorageLockedException`이다(ADR-0012). 실행 중 외부 도구로 보려면 락 파일이 아니라 스냅샷을 쓴다(ADR-0013).
_Avoid_: pid 파일, 잠금 표식

**내구성 수준(Durability)**:
발행이나 정산이 성공한 뒤 그 결과가 어떤 장애까지 견디고 남는지를 정하는 저장소의 성질. 전원 장애까지 견디는 수준(Power loss)과 프로세스 크래시만 견디는 수준(Process crash)이 있다. SQLite 저장소의 기본값은 Process crash다(ADR-0014).
_Avoid_: synchronous, 영속성 모드, fsync 설정

**스냅샷(Snapshot)**:
실행 중인 SQLite 저장소의 일관되고 완전한 사본을 새 파일 하나로 만든 것. `Smq.snapshot(Path)`가 자바 락을 쥔 채 `VACUUM INTO`로 만들며, 외부 SQLite 도구로 열 수 있다. 그동안 다른 연산이 멈추고, 이미 있는 파일은 덮어쓰지 않는다(ADR-0013).
_Avoid_: 백업, 덤프

**큐(Queue)**:
이름으로 식별되며 메시지를 FIFO 순서로 보관하는 곳.
_Avoid_: 토픽, 채널

**선언(Declare)**:
큐를 주어진 속성으로 존재하게 하는 일. 같은 속성으로 다시 선언하면 아무 일도 없고, 속성이 다르면 오류다.
_Avoid_: 생성, create

**메시지(Message)**:
payload, 헤더, 시스템 필드로 이루어진 큐의 단위.
_Avoid_: 이벤트, 작업(job)

**페이로드(Payload)**:
메시지 본문을 담는 불변 값.
_Avoid_: 본문(body), 데이터(data)

**메시지 id(Message id)**:
메시지가 큐에 들어갈 때 큐가 붙이는 식별자. 재전달되어도 바뀌지 않는다.
_Avoid_: 메시지 키, CloudEvents id(프로듀서가 붙이는 별개의 식별자)

**프로듀서(Producer)**:
큐에 메시지를 발행하는 쪽. smq는 프로듀서를 식별하지 않는다.
_Avoid_: publisher, sender

**컨슈머(Consumer)**:
큐에서 청크를 꺼내는 쪽. smq는 컨슈머를 등록하거나 서로 구별하지 않는다.
_Avoid_: subscriber, worker, receiver

### 발행과 꺼내기

**발행(Publish)**:
프로듀서가 큐에 메시지를 넣는 일. 언제나 발행 배치 단위로 이루어진다. 발행 시각과 지연은 저장소가 처리할 때 읽은 벽시계 기준이다.
_Avoid_: send, enqueue, push, produce

**발행 배치(Publish batch)**:
프로듀서가 한 번에 발행하는 메시지 묶음. 전부 발행되거나 하나도 발행되지 않는다.
_Avoid_: 청크(발행하는 쪽에서)

**꺼내기(Pull)**:
컨슈머가 큐에서 준비 상태의 메시지를 청크로 가져가는 일.
_Avoid_: fetch, receive, dequeue, consume, claim

**폴링 간격(Poll interval)**:
꺼내기가 기다리는 동안 비었는지 다시 확인하기 전에 쉬는 시간. 변경 힌트가 없으면 1ms에서 250ms까지 늘어나고, 힌트가 있으면 250ms가 기다림의 상한이다. 지연(Delay)과는 무관하다.
_Avoid_: 백오프, backoff, 지연(이 뜻으로)

**꺼내기 대기 시간(Wait)**:
꺼내기가 메시지를 기다리는 최대 시간. 같은 `Smq`의 다른 연산이 끝나기를 기다리는 시간도 포함한다. 시간이 다하면 빈 청크를 돌려준다. 다만 최대 전달 횟수를 다 쓴 메시지를 dead letter 큐로 옮기는 일에는 이 한도가 없다. 옮길 메시지가 남아 있고 돌려줄 메시지가 없으면, 꺼내기는 시간이 다한 뒤에도 계속 옮긴다. 다 옮기거나, 시간이 다한 뒤 다른 연산 때문에 저장소를 쓸 수 없으면 돌아온다. 이때 옮기지 못한 메시지는 원래 큐에 남아 다음 꺼내기에서 옮겨진다. 꺼내기 외의 연산에는 이 한도가 없다.
_Avoid_: 타임아웃, 폴링 간격(쉬는 시간이며 한도가 아니다), 지연(Delay)

**청크(Chunk)**:
컨슈머가 큐에서 한 번에 꺼낸 메시지 묶음. 묶음 전체가 하나의 리스를 공유한다.
_Avoid_: 배치(꺼내는 쪽에서), fetch batch

**리스(Lease)**:
꺼낸 청크에 대해 컨슈머가 갖는 기한부 점유. 꺼낼 때마다 새로 생기며, 연장해도 같은 리스다. 기한 안에 ACK/NACK되지 않은 메시지는 다시 꺼낼 수 있게 된다. 기한은 저장소가 꺼내기를 처리할 때 읽은 벽시계 기준이므로 시계 변경의 영향을 받는다.
_Avoid_: 가시성 타임아웃, 잠금

**연장(Extend)**:
리스의 기한을 늦추는 일. 기한 판정 시각은 저장소가 연장을 처리하는 시점이다. 단일 활성 컨슈머 큐에서는 기한이 지난 리스를 연장할 수 없다.
_Avoid_: renew, heartbeat, touch

**지연(Delay)**:
메시지를 지정한 시각까지 꺼낼 수 없게 하는 일. 발행할 때나 NACK할 때 줄 수 있다. 시작 시각은 저장소가 연산을 처리할 때 읽은 벽시계 기준이다. 단일 활성 컨슈머 큐에서는 지연이 끝날 때까지 그 뒤 메시지도 막는다. 뒤를 막고 싶지 않은 지연 작업은 단일 활성 컨슈머가 아닌 큐에 발행한다.
_Avoid_: 예약, schedule, 백오프. 꺼내기에서 메시지를 기다리는 시간과 혼동하지 않는다.

### 메시지 상태

세 상태의 정의는 아래와 같다. 다만 `counts()`는 시각을 보지 않고 기록된 상태 전환을 따라 센 근사값이라서, 기한이 지난 리스와 끝난 지연은 다음에 꺼낼 때 반영된다(ADR-0018).

**준비(Ready)**:
지금 꺼낼 수 있는 메시지의 상태.
_Avoid_: 대기, available, visible

**리스 중(Leased)**:
어떤 청크의 리스에 묶여 있는 메시지의 상태.
_Avoid_: 처리 중, in-flight, unacked

**지연됨(Delayed)**:
지정한 시각이 오기 전이라 꺼낼 수 없는 메시지의 상태. ACK되거나 dead letter 큐로 옮겨진 메시지는 상태가 아니라 큐에 더는 없는 것이다.
_Avoid_: 예약됨, scheduled

### 처리 결과

**정산(Settle)**:
리스 중인 메시지에 ACK, NACK, reject 중 하나를 적용해 리스에서 풀어 주는 일. 한 번의 정산에 여러 메시지와 서로 다른 처리 결과를 함께 담을 수 있고, 전부 함께 반영된다.
_Avoid_: 확인, resolve, dispose

**ACK**:
처리를 끝낸 메시지를 큐에서 지우는 일.
_Avoid_: commit, complete, 삭제

**NACK**:
리스 중인 메시지를 다시 꺼낼 수 있게 돌려주는 일. 지연 없이 돌려주면 맨 앞으로 간다.
_Avoid_: 반납, release, requeue

**Reject**:
컨슈머가 재시도해도 소용없다고 판단한 메시지를 전달 횟수와 상관없이 바로 dead letter 큐로 보내는 일.
_Avoid_: NACK(requeue=false), 버리기

**낡은 연산(Stale operation)**:
메시지가 이미 다른 리스로 넘어갔거나 같은 리스로 이미 정산된 뒤에, 또는(단일 활성 컨슈머 큐의 연장은) 리스 기한이 지난 뒤에 그 리스를 근거로 시도한 ACK, NACK, reject, 연장. 효력이 없고 실패가 아니라 결과로 알려진다.
_Avoid_: 만료된 ACK, 충돌

### 재시도와 dead letter

**전달(Delivery)**:
메시지가 청크에 담겨 컨슈머에게 한 번 꺼내지는 일. 결과가 ACK든 NACK든 리스 만료든 한 번의 전달이다.
_Avoid_: 시도(attempt), 소비

**전달 횟수(Delivery count)**:
메시지가 지금까지 전달된 횟수. 최대 전달 횟수와 중복 판단의 근거가 된다.
_Avoid_: 재시도 횟수, read count

**최대 전달 횟수(Max deliveries)**:
큐에 선언하는 전달 횟수의 한도. 이를 다 쓴 메시지는 더 전달되지 않고 dead letter 큐로 옮겨진다.
_Avoid_: 재전달 한도, 재시도 한도, retry limit

**Dead letter 큐(Dead letter queue)**:
최대 전달 횟수를 넘겼거나 reject된 메시지가 옮겨지는 큐. 그 자체로 평범한 큐다.
_Avoid_: DLX, 실패 큐

**Dead letter 이동(Dead-lettering)**:
메시지를 원래 큐에서 지우고 dead letter 큐에 새 메시지로 넣는 일. 그래서 메시지 id와 전달 횟수가 새로 시작된다.
옮겨진 메시지에는 `smq-original-queue`, `smq-original-message-id`, `smq-last-delivery-count`, `smq-moved-at`, `smq-reason`(`rejected` 또는 `max-deliveries`) 헤더가 붙는다. `smq-` 접두사는 시스템 예약이라, 같은 이름의 사용자 헤더는 시스템 값으로 덮어써진다.
_Avoid_: 격리, 버리기

**단일 활성 컨슈머(Single active consumer)**:
한 번에 하나의 청크만 리스될 수 있도록 선언된 큐의 성질. 컨슈머를 구별하지 않으므로 청크를 이미 가진 컨슈머가 다시 꺼내도 막힌다. 순서가 필요한 소비를 위해 쓴다. 지연 중인 메시지보다 앞의 준비 메시지만 꺼내며, 그 뒤 메시지는 지연이 끝날 때까지 막는다.
_Avoid_: 순서 큐, exclusive consumer
