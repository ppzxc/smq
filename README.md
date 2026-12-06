# smq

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
            System.out.println(new String(message.payload(), UTF_8));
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
- **내구성** 기본값 `PROCESS_CRASH`는 프로세스가 죽어도 성공한 발행과 정산을 보존한다. 전원 또는 OS 장애까지 견뎌야 하면 fsync를 지키는 저장 장치에서 `.durability(Durability.POWER_LOSS)`를 지정한다. [ADR 0014](docs/adr/0014-default-durability-survives-process-crash.md)

## 리스너

동기 단건 리스너는 정상 반환 때 ACK하고 예외 때 지정한 지연으로 NACK한다. 청크 리스너는 콜백에서 반환한 `Settlement`만 적용한다. 비동기 단건 리스너는 `CompletionStage` 완료 뒤 정산하고 작업 중 리스를 연장한다.

```java
try (var listener = queue.listen(ListenerOptions.defaults(), message -> process(message))) {
    // 애플리케이션이 종료될 때 close가 진행 중인 처리와 정산을 기다린다.
}
```

`ListenerOptions`에서 동시 처리 수, 청크 상한, 재시도 지연, 리스 길이와 결과 관찰자를 지정한다. 처리가 리스보다 오래 걸리면 리스너가 연장하지만, 연장에 실패하거나 다른 컨슈머가 먼저 가져간 메시지는 `STALE`이 될 수 있다. 전달은 at-least-once이므로 핸들러는 멱등하게 만든다.

소스 검증은 `./gradlew check`로 실행한다. 설계 결정은 [ADR](docs/adr/)에 있다. [MIT 라이선스](LICENSE)
