# smq

[English](README.md) | 한국어

이 문서는 영문 README의 한국어판이다. 두 문서가 다르면 영문판을 따른다.

smq는 별도 브로커 없이 JVM 안에서 동작하는 Java 25 작업 큐다. SQLite에 메시지를 저장하고, 청크 단위 소비와 ACK/NACK, 지연 재시도, dead letter 큐를 지원한다. 인메모리 큐는 `Smq.inMemory().open()`으로 연다.

## 빠른 시작

JDK 25와 `io.github.ppzxc:smq` 의존성이 필요하다. 버전과 설치 방법은 [Maven Central](https://central.sonatype.com/artifact/io.github.ppzxc/smq)에서 확인한다.

SQLite를 쓸 때 JVM에 `--enable-native-access=ALL-UNNAMED`를 지정한다. 모듈 경로에서는 `--enable-native-access=org.xerial.sqlitejdbc`를 쓴다.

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

아래 조건은 개발 브랜치 기준이다. 배포 버전의 동작은 해당 태그의 README에서 확인한다. [GitHub 태그](https://github.com/ppzxc/smq/tags)

- **전달**은 at-least-once다. 리스가 만료되면 같은 메시지가 다시 전달될 수 있으므로 처리는 멱등하게 만든다.
- **SQLite 파일**은 Linux 또는 Windows의 로컬 파일시스템에 두고 JVM 하나에서 한 번만 연다. 이미 열린 파일을 다시 열면 `StorageLockedException`이 발생한다. [ADR 0012](docs/adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)
- **내구성**은 프로세스 크래시까지다. 성공한 발행과 정산은 프로세스가 죽어도 남는다. 전원 또는 OS 장애가 나면 가장 최근 커밋을 잃을 수 있으며, smq는 이 경우를 보장하지 않는다. [ADR 0027](docs/adr/0027-durability-is-fixed-to-process-crash.md)

## 큐 선언과 옵션

같은 이름과 같은 옵션으로 큐를 다시 선언하면 아무 일도 일어나지 않는다. 옵션이 다르면 `QueueDeclarationConflictException`이 발생한다. 이미 선언한 큐는 `smq.queue(name)`으로 열고, `smq.delete(name)`으로 삭제한다.

`smq.alter(name, options)`는 메시지를 그대로 두고 최대 전달 횟수, dead letter 큐, 최대 메시지 수를 바꾼다. 새 옵션은 이미 연 핸들의 다음 발행, 꺼내기, 정산에도 적용된다. 다만 그 핸들의 `options()`는 열 때의 값을 보여 준다. 낮춘 한도를 이미 다 쓴 메시지는 다음 꺼내기에서 dead letter 큐로 옮겨진다. 지연된 메시지는 지연이, 리스 중인 메시지는 리스가 끝난 뒤에 옮겨진다. 단일 활성 컨슈머는 바꿀 수 없고, dead letter 큐가 순환하는 변경은 거부한다. 시작할 때 큐를 선언하는 코드가 있으면 그 옵션도 함께 고친다. 옛 옵션으로 선언하면 충돌한다. [ADR 0035](docs/adr/0035-queue-options-change-only-through-alter.md)

`smq.delete(name)`은 큐를 먼저 없애고 메시지는 나눠서 지운다. 메시지가 많으면 오래 걸리지만 그동안 다른 큐를 쓸 수 있고, 같은 이름으로 다시 선언할 수도 있다. 중간에 끊기면 남은 메시지는 다음에 저장소를 열 때 지운다. `queue.purge()`는 큐를 두고 메시지만 지운다. 시작할 때 큐에 있던 메시지를 리스 중이거나 지연된 것까지 모두 지우고 그 수를 돌려준다. 지운 메시지의 정산은 `STALE`이다. 원자적이지 않으므로, 중간에 예외가 나면 일부만 지워졌을 수 있다. [ADR 0036](docs/adr/0036-queue-deletion-hides-the-queue-then-removes-messages-in-parts.md)

`QueueOptions`에서 최대 전달 횟수, dead letter 큐, 단일 활성 컨슈머, 최대 메시지 수를 지정한다.

- `maxDeliveries(limit, deadLetterQueue)`: 한도를 다 쓴 메시지는 다음 꺼내기에서 dead letter 큐로 옮겨진다. 한도를 지정하지 않으면 기본값은 무제한이다. 한도를 지정할 때는 dead letter 큐도 함께 지정해야 한다. [ADR 0001](docs/adr/0001-no-default-delivery-limit.md)
- `deadLetterQueue(name)`: reject한 메시지를 옮길 큐를 지정한다. 옮겨진 메시지에는 원래 큐와 메시지 id, 이동 사유를 담은 `smq-` 헤더가 붙는다.
- `singleActiveConsumer(true)`: 한 번에 하나의 청크만 리스한다. 순서가 필요한 소비에 쓴다. 지연 중인 메시지가 있으면 그 뒤의 메시지도 지연이 끝날 때까지 꺼내지 않는다.
- `maxMessages(limit)`: 큐에 쌓을 수 있는 메시지 수를 정한다. 리스 중이거나 지연된 메시지도 센다. 한도를 넘는 발행은 `QueueFullException`으로 거부되고 하나도 저장되지 않는다. 동시에 발행하면 커밋 하나에 담긴 만큼 한도를 넘을 수 있다. dead letter 큐로 옮기기와 재투입은 한도와 상관없이 된다. 지정하지 않으면 무제한이다. [ADR 0038](docs/adr/0038-a-full-queue-refuses-publishes.md)

메시지는 `OutgoingMessage`에 헤더(`withHeaders`)와 발행 지연(`withDelay`)을 붙일 수 있다. `publish(List<OutgoingMessage>)`는 배치 전체를 한 번에 발행한다.

## 정산과 리스

`queue.pull(max, wait)`은 청크를 리스하고, 기본 리스 길이를 바꾸려면 `queue.pull(max, wait, leaseDuration)`을 쓴다. 청크의 모든 메시지는 하나의 리스를 공유한다.

한 청크 안의 메시지는 같은 정산에서 서로 다른 결과를 받을 수 있다. `chunk.settle().ack(id).nack(retryId, Duration.ofSeconds(5)).reject(badId).build()`처럼 만들고 `queue.settle(settlement)`로 적용한다. 한 번의 정산에 담긴 결과는 함께 반영된다. `queue.settle(...)`은 메시지별 `Outcome`을 돌려주며, 이미 다른 리스로 넘어갔거나 정산된 메시지는 실패가 아니라 `STALE`로 알려 준다.

dead letter 큐에서 꺼낸 메시지는 `chunk.settle().redrive(id)`로 원래 큐에 다시 넣는다. 원래 큐에는 새 메시지로 들어가므로 메시지 id, 전달 횟수, 발행 시각이 새로 시작되고 순서는 맨 뒤다. `smq-original-queue` 헤더가 없는 메시지는 `IllegalArgumentException`으로 거부한다. 원래 큐가 없으면 `QueueNotFoundException`이 발생하고 그 정산은 하나도 반영되지 않는다. [ADR 0037](docs/adr/0037-redrive-is-a-settlement-of-a-dead-letter.md)

처리가 길어지면 `queue.extend(chunk, leaseDuration)`으로 리스를 연장한다. 지연 없이 NACK한 메시지는 바로 다시 꺼낼 수 있다. 지연된 메시지가 있는 동안 다른 메시지를 꺼냈다. 그 메시지를 지연 없이 NACK하면 인메모리 저장소는 맨 앞으로 옮기지 않는다. 따라서 다음 꺼내기가 지연됐던 메시지를 먼저 고를 수 있다. 지연 NACK은 지정한 시각까지 그 메시지를 꺼낼 수 없게 한다. `singleActiveConsumer(true)` 큐에서는 지연이 끝날 때까지 뒤의 메시지도 꺼내지 않는다.

## 리스너

동기 단건 리스너는 정상 반환 때 ACK하고 예외 때 재시도 지연을 붙여 NACK한다. 청크 리스너는 콜백에서 반환한 `Settlement`만 적용한다. 비동기 단건 리스너는 `CompletionStage` 완료 뒤 정산한다. 단건 리스너는 모두 작업 중 리스를 연장한다.

```java
try (var listener = queue.listen(ListenerOptions.defaults(), message -> process(message))) {
    // 애플리케이션이 종료될 때 close가 진행 중인 처리와 정산을 기다린다.
}
```

`ListenerOptions`에서 동시 처리 수, 청크 상한, 재시도 지연과 최대 재시도 지연, 리스 길이와 결과 관찰자를 지정한다. 청크 리스너는 `listenChunks`, 비동기 단건 리스너는 `listenAsync`로 시작한다.

`listen`과 `listenAsync`는 핸들러나 stage가 끝날 때까지 리스를 자동으로 연장한다. 연장에 실패하거나 다른 컨슈머가 먼저 가져간 메시지는 `STALE`이 될 수 있다. 연장 결과도 관찰자의 `onOutcomes`로 오고, 핸들러가 도는 동안 다른 스레드에서 올 수 있다. 끝나지 않는 핸들러는 리스너나 프로세스가 끝날 때까지 메시지를 잡으며, 단일 활성 컨슈머 큐에서는 큐 전체를 막는다. 그러므로 핸들러 안의 외부 호출에는 시간 제한을 둔다. [ADR 0034](docs/adr/0034-synchronous-listener-extends-leases.md)

청크 리스너는 리스를 연장하지 않으므로 처리 시간보다 긴 리스를 지정한다. 리스가 더 짧으면 처리가 끝나기 전에 다른 컨슈머나 같은 리스너의 다른 스레드가 같은 메시지를 다시 받을 수 있다.

`listen`과 `listenAsync`의 재시도 지연은 전달할 때마다 두 배로 늘고 최대 재시도 지연에서 멈춘다. `ListenerOptions.defaults()`는 1초에서 시작해 5분에서 멈춘다. 최대 재시도 지연을 지정하지 않는 생성자는 고정 지연을 쓴다. 최대 전달 횟수를 다 쓴 메시지에는 지연을 붙이지 않으므로 바로 dead letter 큐로 옮겨진다. 보통 큐에서는 뒤의 메시지가 지연된 메시지를 앞지른다. 단일 활성 컨슈머 큐에서는 순서를 지키려고 지연이 끝날 때까지 뒤의 메시지도 기다린다. [ADR 0030](docs/adr/0030-listener-retry-delay-grows-with-each-delivery.md)

`listenAsync`에서 stage를 기다리는 메시지는 OS 스레드를 잡지 않으므로 동시 처리 수를 크게 정해도 된다. 핸들러와 결과 관찰자는 리스너가 필요할 때 만드는 플랫폼 스레드에서 돈다. 핸들러가 stage를 돌려주지 않고 막혀 있으면 그동안 스레드 하나를 잡는다. 그런 핸들러에는 동시 처리 수만큼 OS 스레드가 필요하다. 프로세스의 스레드 한도에 걸리면 리스너가 멈출 수 있다. 가상 스레드에서 CPU를 오래 쓰는 애플리케이션에서는 그동안 `listenAsync`도 멈추므로 `listen`을 쓴다. 그동안은 `listen`의 리스 연장도 멈추고, 연장 중이던 메시지의 정산도 기다릴 수 있다. 이런 애플리케이션에서는 처리 시간의 두 배보다 긴 리스를 지정한다. stage를 완료한 스레드는 정산을 기다리지 않으므로, stage가 완료된 직후에는 메시지가 아직 정산되지 않았을 수 있다. [ADR 0029](docs/adr/0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md)

다시 처리해도 소용없는 메시지는 `listen`이나 `listenAsync`의 핸들러에서 `RejectMessageException`을 던져 reject한다. 비동기 핸들러는 stage를 이 예외로 끝내도 된다. 메시지는 재시도 없이 바로 dead letter 큐로 간다. dead letter 큐가 없는 큐에서는 재시도 지연을 붙여 NACK한다. [ADR 0032](docs/adr/0032-listener-rejects-a-message-by-exception.md)

실패는 결과 관찰자의 `onError`로 큐 이름, 메시지 id, 예외와 함께 온다. 관찰자를 지정하지 않으면 `ListenerObserver.logging()`이 `System.Logger`에 WARNING으로 쓴다. 로거 이름은 `io.github.ppzxc.smq.QueueListener`다. 큐 삭제나 예상하지 못한 오류로 워커가 끝나면 관찰자와 상관없이 ERROR 로그가 남는다. [ADR 0031](docs/adr/0031-listener-failures-are-logged-by-default.md)

꺼내는 중에 저장소 오류가 나면 리스너는 결과 관찰자에 알리고 잠시 뒤 다시 꺼낸다. `Smq`를 닫으면 리스너도 알림 없이 끝난다. 그때 처리 중이던 메시지는 정산하지 못하고 다시 전달될 수 있으며, 이 실패는 `onError`로 알린다. `stop()`은 종료만 요청하고 진행 중인 처리를 기다리지 않는다. 콜백 안에서 부른 `close()`도 같다. 비동기 핸들러가 돌려주는 `CompletionStage` 안에서는 `work.thenRun(listener::stop)`처럼 `stop()`을 부른다. 거기서 `close()`를 부르면 stage와 `close()`가 서로 기다려 끝나지 않는다.

종료 시간이 정해져 있으면 `listener.close(Duration.ofSeconds(20))`처럼 시간 제한을 준다. 그 안에 모두 끝나면 `true`다. 시간이 지나면 리스 연장을 멈추고, 남은 핸들러를 인터럽트하고, `false`를 돌려준다. `listen`과 `listenAsync`는 인터럽트로 실패한 메시지를 지연 없이 돌려준다. `listenChunks`의 메시지는 리스가 끝나면 다시 전달된다. `false`를 받으면 `Smq`를 닫기 전에 `close(Duration.ofSeconds(1))`처럼 한 번 더 불러 메시지를 돌려줄 시간을 준다.

인터럽트를 무시하는 핸들러는 계속 돌면서 JVM을 살려 두고, 그 메시지는 리스가 끝나면 다시 전달된다. `listenAsync`는 stage를 더 기다리지 않고 메시지를 돌려주므로, stage가 아직 도는 동안 같은 메시지가 다시 전달될 수 있다. `false`를 받은 뒤의 `close()`는 남은 핸들러가 끝날 때까지 기다린다. try-with-resources도 `close()`를 부르므로 이때는 쓰지 않는다. [ADR 0033](docs/adr/0033-listener-close-with-timeout-interrupts-handlers.md)

## 관찰과 스냅샷

`smq.queues()`는 선언된 큐 이름을 이름순으로 돌려준다. `queue.counts()`는 `ready`, `leased`, `delayed` 수를 돌려준다. 시각을 보지 않고 기록된 상태 전환을 따라 센 근사값이므로, 기한이 지난 리스와 끝난 지연은 다음에 꺼낼 때 반영된다. [ADR 0018](docs/adr/0018-counts-is-an-approximation-from-recorded-transitions.md)

`queue.oldestReadyPublishedAt()`은 맨 앞 준비 메시지의 발행 시각을 돌려준다. 준비 메시지가 없으면 비어 있다. 지금 시각에서 이 값을 빼면 소비가 발행보다 얼마나 늦는지 알 수 있다. 이 차이가 계속 커지면 소비가 발행을 따라가지 못하는 것이다. 이 값도 기한이 지난 리스와 끝난 지연을 다음에 꺼낼 때 반영한다. 지연하거나 NACK한 메시지도 처음 발행한 시각으로 센다.

SQLite 저장소는 `smq.snapshot(target)`으로 실행 중인 파일의 일관된 사본을 만들 수 있다. 이미 있는 파일은 덮어쓰지 않는다. 조금씩 복사하고 그 사이에 다른 연산을 돌리므로 연산은 느려지지만 끝날 때까지 멈추지는 않는다. 사본에는 스냅샷 중에 성공한 연산도 담길 수 있다. 지운 메시지의 내용은 사본에 남지 않는다. 다만 `delete`나 `purge`가 도는 중에 뜨면 아직 지우지 않은 메시지가 담긴다. 복사하는 동안에는 `delete`, `purge`, `close`가 기다린다. `close`가 끝난 뒤에도 사본을 만드는 중일 수 있으므로, 프로세스는 `snapshot`이 돌아온 뒤에 끝낸다. 만드는 동안 대상 디렉터리에 사본 두 개만큼의 빈 공간이 필요하다. [ADR 0039](docs/adr/0039-snapshot-copies-in-steps-and-runs-other-operations-between-them.md) 인메모리 저장소는 스냅샷을 지원하지 않는다.

소스 검증은 `./gradlew check`로 실행한다. 설계 결정은 [ADR](docs/adr/)에 있다. [MIT 라이선스](LICENSE)
