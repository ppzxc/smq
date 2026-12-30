# smq

[English](README.md) | 한국어

이 문서는 영문 README의 한국어판이다. 두 문서가 다르면 영문판을 따른다.

smq는 JVM 안에서 동작하는 Java 25 작업 큐다. 별도 브로커는 필요 없다. smq는 메시지를 SQLite에 저장하고 청크 단위로 전달한다. ACK, NACK, 지연 재시도, dead letter 큐를 지원한다. 인메모리 큐는 `Smq.inMemory().open()`으로 연다.

## 빠른 시작

JDK 25와 `io.github.ppzxc:smq` 의존성이 필요하다. 최신 버전과 설치 방법은 [Maven Central](https://central.sonatype.com/artifact/io.github.ppzxc/smq)에서 확인한다.

SQLite를 쓰면 JVM을 `--enable-native-access=ALL-UNNAMED`로 시작한다. 모듈 경로에서는 `--enable-native-access=org.xerial.sqlitejdbc`를 쓴다.

```java
import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.ppzxc.smq.OutgoingMessage;
import io.github.ppzxc.smq.QueueOptions;
import io.github.ppzxc.smq.Smq;
import java.nio.file.Path;
import java.time.Duration;

void main() throws InterruptedException {
    try (var smq = Smq.sqlite(Path.of("smq.db")).open()) {
        var queue = smq.declare("orders", QueueOptions.defaults());
        queue.publish(OutgoingMessage.of("hello".getBytes(UTF_8)));

        var chunk = queue.pull(100, Duration.ofSeconds(5));
        for (var message : chunk.messages()) {
            System.out.println(new String(message.payload().toByteArray(), UTF_8));
        }
        if (!queue.settle(chunk.ackAll()).allOk()) {
            throw new IllegalStateException("Some messages could not be acknowledged");
        }
    }
}
```

## 운영 조건

아래 조건은 개발 브랜치에 적용한다. 배포 버전은 그 버전 태그의 README를 읽는다. [GitHub 태그](https://github.com/ppzxc/smq/tags)

- **전달**은 at-least-once다. 리스가 만료되면 smq가 같은 메시지를 다시 전달할 수 있다. 그러므로 컨슈머를 멱등하게 만든다.
- **SQLite 파일**은 Linux 또는 Windows의 로컬 파일시스템에 둔다. 파일은 JVM 하나에서 한 번만 연다. 이미 열린 파일을 다시 열면 smq가 `StorageLockedException`을 던진다. [ADR 0012](docs/adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)
- **내구성**은 프로세스 크래시까지다. 프로세스가 죽어도 성공한 발행과 정산은 남는다. 전원 장애나 OS 장애가 나면 가장 최근 커밋을 잃을 수 있다. smq는 이 경우를 보장하지 않는다. [ADR 0027](docs/adr/0027-durability-is-fixed-to-process-crash.md)

## 큐 선언과 옵션

같은 이름과 같은 옵션으로 큐를 다시 선언하면 아무것도 바뀌지 않는다. 옵션이 다르면 smq가 `QueueDeclarationConflictException`을 던진다. 선언한 큐는 `smq.queue(name)`으로 연다. 큐는 `smq.delete(name)`으로 삭제한다.

`QueueOptions`에서 아래 한도와 동작을 지정한다.

- `maxDeliveries(limit, deadLetterQueue)`는 최대 전달 횟수를 지정한다. 메시지가 전달 횟수를 다 쓰면 다음 꺼내기가 그 메시지를 dead letter 큐로 옮긴다. 기본값은 무제한이다. 한도를 지정하면 dead letter 큐도 함께 지정해야 한다. [ADR 0001](docs/adr/0001-no-default-delivery-limit.md)
- `deadLetterQueue(name)`는 reject한 메시지를 받는 큐를 지정한다. 옮긴 메시지에는 `smq-` 헤더가 붙는다. 이 헤더는 원래 큐, 원래 메시지 id, 이동 사유를 담는다.
- `singleActiveConsumer(true)`는 한 번에 청크 하나만 리스한다. 메시지 순서가 중요할 때 쓴다. 지연 중인 메시지가 있으면 그 뒤의 메시지도 지연이 끝날 때까지 기다린다.
- `maxMessages(limit)`는 큐에 둘 수 있는 최대 메시지 수를 지정한다. 리스 중인 메시지와 지연된 메시지도 센다. 기본값은 무제한이다. [ADR 0038](docs/adr/0038-a-full-queue-refuses-publishes.md)

발행하면 큐의 메시지 수가 `maxMessages` 한도를 넘는 경우, smq는 `QueueFullException`을 던지고 메시지를 하나도 저장하지 않는다. 동시에 발행하면 한도를 넘을 수 있다. 초과분은 커밋 하나에 담긴 메시지 수 이하다. dead letter 큐로 옮기기와 재투입은 한도를 무시한다.

### 옵션 변경

`smq.alter(name, options)`는 최대 전달 횟수, dead letter 큐, 최대 메시지 수를 바꾼다. 메시지는 그대로 둔다.

- 이미 연 핸들에는 다음 발행, 꺼내기, 정산부터 새 옵션을 적용한다. 그 핸들의 `options()`는 계속 열 때의 값을 돌려준다.
- 최대 전달 횟수를 낮추면 일부 메시지는 전달 횟수를 이미 다 쓴 상태가 될 수 있다. 다음 꺼내기가 그 메시지를 dead letter 큐로 옮긴다.
- 지연된 메시지는 지연이 끝난 뒤에 옮긴다. 리스 중인 메시지는 리스가 끝난 뒤에 옮긴다.
- `singleActiveConsumer`는 바꿀 수 없다. smq는 dead letter 큐가 순환하는 변경을 거부한다.
- 시작 코드가 큐를 선언하면 그 옵션도 함께 고친다. 옛 옵션으로 선언하면 충돌한다.

[ADR 0035](docs/adr/0035-queue-options-change-only-through-alter.md)를 참고한다.

### 큐 삭제와 비우기

`smq.delete(name)`은 큐를 먼저 없애고 메시지를 나눠서 삭제한다. 큰 큐는 오래 걸린다. 그동안 다른 큐를 쓸 수 있고, 같은 이름으로 다시 선언할 수도 있다. 삭제가 중간에 끊기면 smq는 다음에 저장소를 열 때 남은 메시지를 삭제한다.

`queue.purge()`는 큐를 두고 메시지만 삭제한다. 시작할 때 큐에 있던 메시지를 모두 삭제한다. 리스 중인 메시지와 지연된 메시지도 삭제한다. 삭제한 메시지 수를 돌려준다.

삭제한 메시지를 정산하면 결과는 `STALE`이다. 비우기는 원자적이지 않다. 그러므로 예외가 나면 메시지를 일부만 삭제했을 수 있다. [ADR 0036](docs/adr/0036-queue-deletion-hides-the-queue-then-removes-messages-in-parts.md)을 참고한다.

## 발행

`OutgoingMessage`에 헤더를 붙이려면 `withHeaders`를 쓴다. 지연을 붙이려면 `withDelay`를 쓴다. `publish(List<OutgoingMessage>)`는 배치 전체를 한 번에 발행한다.

## 정산과 리스 연장

`queue.pull(max, wait)`은 청크를 리스한다. 리스 길이를 바꾸려면 `queue.pull(max, wait, leaseDuration)`을 쓴다. 청크의 모든 메시지는 리스 하나를 함께 쓴다.

정산 하나에서 청크의 메시지마다 다른 결과를 줄 수 있다. `chunk.settle().ack(id).nack(retryId, Duration.ofSeconds(5)).reject(badId).build()`로 정산을 만든다. 그다음 `queue.settle(settlement)`로 적용한다. smq는 정산 하나의 결과를 모두 함께 반영한다.

`queue.settle(...)`은 메시지마다 `Outcome`을 돌려준다. 이미 정산한 메시지의 결과는 실패가 아니라 `STALE`이다. 다른 리스가 잡은 메시지의 결과도 `STALE`이다.

지연 없이 NACK한 메시지는 바로 다시 꺼낼 수 있다. 지연 NACK한 메시지는 지정한 시각 전에는 꺼낼 수 없다. `singleActiveConsumer(true)` 큐에서는 뒤의 메시지도 지연이 끝날 때까지 기다린다.

인메모리 저장소에는 순서 예외가 하나 있다. 조건은 다음과 같다.

1. 메시지 하나가 지연 중이다.
2. 다른 메시지를 꺼낸다.
3. 꺼낸 메시지를 지연 없이 NACK한다.

인메모리 저장소는 꺼냈던 메시지를 맨 앞으로 옮기지 않는다. 그러므로 다음 꺼내기가 지연됐던 메시지를 먼저 고를 수 있다.

작업 시간이 리스 길이보다 길면 `queue.extend(chunk, leaseDuration)`으로 리스를 연장한다.

### dead letter 재투입

재투입은 dead letter 큐의 메시지를 원래 큐에 다시 넣는다. 메시지를 재투입하려면 `chunk.settle().redrive(id)`로 정산한다. 메시지는 새 메시지로 원래 큐의 맨 뒤에 들어간다. 메시지 id, 전달 횟수, 발행 시각이 새로 시작한다.

`smq-original-queue` 헤더가 없는 메시지를 재투입하면 smq가 `IllegalArgumentException`을 던진다. 원래 큐가 없으면 smq는 `QueueNotFoundException`을 던지고 그 정산을 하나도 반영하지 않는다. [ADR 0037](docs/adr/0037-redrive-is-a-settlement-of-a-dead-letter.md)을 참고한다.

## 리스너

리스너는 메시지를 꺼내고 핸들러를 부른다. 다음 세 가지 중 하나를 고른다.

| 메서드 | 핸들러 | 정산 | 리스 연장 |
| --- | --- | --- | --- |
| `listen` | 메시지 하나, 동기 | 정상 반환하면 ACK. 예외가 나면 재시도 지연을 붙여 NACK. | 한다 |
| `listenAsync` | 메시지 하나, `CompletionStage` 반환 | stage가 완료된 뒤 `listen`과 같게 정산 | 한다 |
| `listenChunks` | 청크 하나 | 콜백이 반환한 `Settlement`만 적용 | 하지 않는다 |

```java
try (var listener = queue.listen(ListenerOptions.defaults(), message -> process(message))) {
    // 애플리케이션이 종료될 때 close가 진행 중인 처리와 정산을 기다린다.
}
```

`ListenerOptions`는 동시 처리 수, 청크 상한, 리스 길이, 결과 관찰자를 지정한다. 재시도 지연과 최대 재시도 지연도 지정한다.

### 리스너의 리스

`listen`과 `listenAsync`는 핸들러나 stage가 끝날 때까지 리스를 연장한다. 연장에 실패하거나 다른 컨슈머가 메시지를 가져가면 결과가 `STALE`일 수 있다. 결과 관찰자는 `onOutcomes`로 연장 결과도 받는다. 이 호출은 핸들러가 도는 동안 다른 스레드에서 올 수 있다.

끝나지 않는 핸들러는 리스너나 프로세스가 끝날 때까지 메시지를 잡는다. 단일 활성 컨슈머 큐에서는 그 핸들러가 큐 전체를 막는다. 핸들러 안의 외부 호출마다 시간 제한을 둔다. [ADR 0034](docs/adr/0034-synchronous-listener-extends-leases.md)를 참고한다.

`listenChunks`는 리스를 연장하지 않는다. 처리 시간보다 긴 리스 길이를 지정한다. 리스가 더 짧으면 처리를 끝내기 전에 같은 메시지를 다시 받을 수 있다. 다른 컨슈머나 같은 리스너의 다른 스레드가 받을 수 있다.

### 재시도

`listen`과 `listenAsync`의 재시도 지연은 전달할 때마다 두 배로 늘고 최대 재시도 지연에서 멈춘다. `ListenerOptions.defaults()`는 1초에서 시작하고 최대 5분이다. 최대 재시도 지연을 받지 않는 생성자는 고정 지연을 쓴다.

전달 횟수를 다 쓴 메시지에는 지연을 붙이지 않는다. 그러므로 그 메시지는 바로 dead letter 큐로 옮겨진다. 보통 큐에서는 뒤의 메시지가 지연된 메시지를 앞지를 수 있다. 단일 활성 컨슈머 큐에서는 지연이 끝날 때까지 뒤의 메시지가 기다린다. 그래서 순서가 유지된다. [ADR 0030](docs/adr/0030-listener-retry-delay-grows-with-each-delivery.md)을 참고한다.

재시도가 소용없으면 `listen`이나 `listenAsync`의 핸들러에서 `RejectMessageException`을 던진다. 비동기 핸들러는 stage를 이 예외로 끝내도 된다. 메시지는 재시도 없이 dead letter 큐로 간다. dead letter 큐가 없는 큐에서는 리스너가 재시도 지연을 붙여 NACK한다. [ADR 0032](docs/adr/0032-listener-rejects-a-message-by-exception.md)를 참고한다.

### 스레드

`listenAsync`에서 stage를 기다리는 메시지는 OS 스레드를 잡지 않는다. 그러므로 동시 처리 수를 크게 정해도 된다. 핸들러와 결과 관찰자는 플랫폼 스레드에서 돈다. 리스너는 필요할 때 이 스레드를 만든다.

핸들러가 stage를 돌려주기 전에 막히면 그동안 스레드 하나를 잡는다. 그런 핸들러에는 동시 처리 수만큼 OS 스레드가 필요하다. 프로세스가 스레드 한도에 걸리면 리스너가 멈출 수 있다.

애플리케이션이 가상 스레드에서 CPU를 오래 쓰면 `listen`을 쓴다. 그 작업 동안에는 `listenAsync`가 멈춘다. `listen`의 리스 연장도 그동안 멈춘다. 연장 중이던 메시지의 정산은 기다릴 수 있다. 이런 애플리케이션에서는 처리 시간의 두 배보다 긴 리스 길이를 지정한다.

stage를 완료한 스레드는 정산을 기다리지 않는다. 그러므로 stage가 완료된 직후에는 메시지가 아직 정산되지 않았을 수 있다. [ADR 0029](docs/adr/0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md)를 참고한다.

### 실패

결과 관찰자의 `onError`는 실패마다 큐 이름, 메시지 id, 예외를 받는다. 관찰자를 지정하지 않으면 `ListenerObserver.logging()`이 `System.Logger`에 WARNING을 쓴다. 로거 이름은 `io.github.ppzxc.smq.QueueListener`다.

큐가 삭제되거나 예상하지 못한 오류가 나면 워커가 끝날 수 있다. 그때 리스너는 관찰자와 상관없이 ERROR 로그를 남긴다. [ADR 0031](docs/adr/0031-listener-failures-are-logged-by-default.md)을 참고한다.

꺼내는 중에 저장소 오류가 나면 리스너는 결과 관찰자에 알리고 잠시 뒤 다시 꺼낸다.

### 리스너 종료

`close()`는 진행 중인 핸들러와 정산을 기다린다. `stop()`은 종료만 요청하고 기다리지 않는다. 콜백 안에서 부른 `close()`는 `stop()`과 같다.

비동기 핸들러가 돌려주는 `CompletionStage` 안에서는 `stop()`을 부른다. 예를 들면 `work.thenRun(listener::stop)`이다. 거기서 `close()`를 부르지 않는다. 부르면 stage와 `close()`가 서로 기다려 끝나지 않는다.

`Smq`를 닫으면 리스너도 알림 없이 끝난다. 그때 처리 중이던 메시지는 정산할 수 없고, smq가 다시 전달할 수 있다. `onError`가 이 실패를 알린다.

종료 시간이 정해져 있으면 `listener.close(Duration.ofSeconds(20))`처럼 시간 제한을 준다. 시간 안에 모두 끝나면 `true`를 돌려준다. 시간이 지나면 다음을 차례로 한다.

1. 리스 연장을 멈춘다.
2. 남은 핸들러를 인터럽트한다.
3. `false`를 돌려준다.

`listen`과 `listenAsync`는 인터럽트로 실패한 메시지를 지연 없이 큐에 돌려준다. `listenChunks`의 메시지는 리스가 끝난 뒤 smq가 다시 전달한다.

결과가 `false`면 `Smq`를 닫기 전에 짧은 시간 제한을 주고 `close`를 한 번 더 부른다. 예를 들면 `close(Duration.ofSeconds(1))`이다. 리스너가 메시지를 돌려줄 시간이 생긴다.

인터럽트를 무시하는 핸들러는 계속 돌면서 JVM 종료를 막는다. smq는 리스가 끝난 뒤 그 메시지를 다시 전달한다. `listenAsync`는 stage를 기다리지 않고 메시지를 돌려준다. 그러므로 stage가 도는 동안 smq가 같은 메시지를 다시 전달할 수 있다.

`false`를 받은 뒤 시간 제한 없이 부른 `close()`는 남은 핸들러가 끝날 때까지 기다린다. try-with-resources도 `close()`를 부른다. 그러므로 이 경우에는 try-with-resources를 쓰지 않는다. [ADR 0033](docs/adr/0033-listener-close-with-timeout-interrupts-handlers.md)을 참고한다.

## 큐 관찰

- `smq.queues()`는 선언된 큐 이름을 이름순으로 돌려준다.
- `queue.counts()`는 `ready`, `leased`, `delayed` 메시지 수를 돌려준다.
- `queue.oldestReadyPublishedAt()`은 맨 앞 준비 메시지의 발행 시각을 돌려준다. 준비 메시지가 없으면 값이 비어 있다.

`counts()`의 수는 근사값이다. smq는 기록한 상태 전환을 세고 시각을 읽지 않기 때문이다. 만료된 리스와 끝난 지연은 다음 꺼내기 뒤에야 수에 반영한다. [ADR 0018](docs/adr/0018-counts-is-an-approximation-from-recorded-transitions.md)을 참고한다.

소비가 얼마나 늦는지 보려면 현재 시각에서 `oldestReadyPublishedAt()`을 뺀다. 이 차이가 계속 커지면 컨슈머가 발행자보다 느린 것이다. 이 값도 만료된 리스와 끝난 지연을 다음 꺼내기 뒤에야 반영한다. 지연하거나 NACK한 메시지는 처음 발행한 시각으로 센다.

## 스냅샷

`smq.snapshot(target)`은 사용 중인 SQLite 파일의 일관된 사본을 만든다. 이미 있는 파일은 덮어쓰지 않는다. 인메모리 저장소는 스냅샷을 지원하지 않는다.

대상 디렉터리에는 사본 두 개만큼의 빈 공간이 있어야 한다.

smq는 파일을 조금씩 복사하고 그 사이에 다른 연산을 실행한다. 다른 연산은 느려지지만 전체 복사가 끝나기를 기다리지는 않는다. 복사하는 동안 `delete`, `purge`, `close`는 기다린다.

사본에는 스냅샷 중에 성공한 연산이 담길 수 있다. 삭제한 메시지의 내용은 담기지 않는다. `delete`나 `purge`가 도는 중에 사본을 만들면 아직 삭제하지 않은 메시지가 담긴다.

`close`가 돌아온 뒤에도 smq는 사본을 계속 쓰고 있을 수 있다. `snapshot`이 돌아온 뒤에만 프로세스를 끝낸다. [ADR 0039](docs/adr/0039-snapshot-copies-in-steps-and-runs-other-operations-between-them.md)를 참고한다.

## 개발

소스는 `./gradlew check`로 검사한다. 설계 결정은 [ADR](docs/adr/)에 있다.

smq에는 [MIT 라이선스](LICENSE)를 적용한다.
