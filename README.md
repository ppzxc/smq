# smq

English | [한국어](README.ko.md)

smq is a Java 25 work queue that runs inside your JVM. It needs no separate broker. It stores messages in SQLite, delivers them in chunks, and supports ACK and NACK, delayed retries, and dead letter queues. To use an in-memory queue, open it with `Smq.inMemory().open()`.

## Quick start

You need JDK 25 and the `io.github.ppzxc:smq` dependency. See [Maven Central](https://central.sonatype.com/artifact/io.github.ppzxc/smq) for the latest version and installation instructions.

When you use SQLite, start the JVM with `--enable-native-access=ALL-UNNAMED`. On the module path, use `--enable-native-access=org.xerial.sqlitejdbc`.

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

## Operating conditions

These conditions describe the development branch. For a released version, read the README at its tag. [GitHub tags](https://github.com/ppzxc/smq/tags)

- **Delivery** is at-least-once. When a lease expires, the same message can be delivered again, so make your processing idempotent.
- **The SQLite file** must be on a local file system on Linux or Windows. Open it once, from one JVM. Opening a file that is already open throws `StorageLockedException`. [ADR 0012](docs/adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)
- **Durability** covers a process crash. A successful publish or settlement survives when the process dies. After a power or OS failure, the most recent commits can be lost. smq makes no guarantee for that case. [ADR 0027](docs/adr/0027-durability-is-fixed-to-process-crash.md)

## Declare queues and set options

Declaring a queue again with the same name and the same options does nothing. Different options throw `QueueDeclarationConflictException`. Open a queue that is already declared with `smq.queue(name)`. Delete it with `smq.delete(name)`.

Set these limits and behaviors in `QueueOptions`:

- `maxDeliveries(limit, deadLetterQueue)`: a message that has used up the limit moves to the dead letter queue at the next pull. The default is unlimited. When you set a limit, you must also name a dead letter queue. [ADR 0001](docs/adr/0001-no-default-delivery-limit.md)
- `deadLetterQueue(name)`: names the queue that receives rejected messages. A moved message carries `smq-` headers with its original queue, its original message id, and the reason for the move.
- `singleActiveConsumer(true)`: leases only one chunk at a time. Use it when order matters. A delayed message also holds back every message behind it until the delay ends.
- `maxMessages(limit)`: limits how many messages the queue stores, including leased and delayed messages. A publish that would exceed the limit throws `QueueFullException` and stores nothing. Concurrent publishes can exceed the limit by the number of messages that share one commit. Moves to a dead letter queue and redrives ignore the limit. The default is unlimited. [ADR 0038](docs/adr/0038-a-full-queue-refuses-publishes.md)

### Change options

`smq.alter(name, options)` changes the delivery limit, the dead letter queue, and the message limit. It keeps the messages.

- The new options apply to the next publish, pull, and settlement of every handle that is already open. The `options()` method of such a handle still returns the values from when it was opened.
- If you lower the delivery limit, messages that have already used it up move to the dead letter queue at the next pull. A delayed message moves after its delay ends, and a leased message moves after its lease ends.
- You cannot change `singleActiveConsumer`. smq refuses a change that would make dead letter queues form a cycle.
- If your startup code declares the queue, update the options there too. Declaring the queue with the old options causes a conflict.

[ADR 0035](docs/adr/0035-queue-options-change-only-through-alter.md)

### Delete or purge a queue

`smq.delete(name)` removes the queue first and then deletes its messages in parts. A large queue takes a long time, but you can use other queues meanwhile, and you can declare the same name again. If the deletion is interrupted, smq deletes the remaining messages the next time it opens the storage.

`queue.purge()` keeps the queue and deletes only its messages. It deletes every message that was in the queue when it started, including leased and delayed messages, and returns their number. Settling a purged message returns `STALE`. A purge is not atomic, so an exception can leave some messages deleted and others not. [ADR 0036](docs/adr/0036-queue-deletion-hides-the-queue-then-removes-messages-in-parts.md)

## Publish

Add headers to an `OutgoingMessage` with `withHeaders`, and a delay with `withDelay`. `publish(List<OutgoingMessage>)` publishes the whole batch at once.

## Settle messages and extend leases

`queue.pull(max, wait)` leases a chunk. To replace the default lease duration, use `queue.pull(max, wait, leaseDuration)`. All messages in a chunk share one lease.

One settlement can give each message in a chunk a different result. Build it with `chunk.settle().ack(id).nack(retryId, Duration.ofSeconds(5)).reject(badId).build()` and apply it with `queue.settle(settlement)`. smq applies all results of a settlement together. `queue.settle(...)` returns an `Outcome` for each message. A message that is already settled, or that another lease now holds, returns `STALE` instead of failing.

A NACK without a delay makes the message available again at once. A NACK with a delay hides the message until the given time. In a `singleActiveConsumer(true)` queue, the messages behind it also wait until the delay ends.

The in-memory storage has one ordering exception. Suppose that you pull a message while another message is delayed, and then NACK the pulled message without a delay. The in-memory storage does not move it to the front, so the next pull can choose the message that was delayed first.

If processing takes long, extend the lease with `queue.extend(chunk, leaseDuration)`.

### Redrive dead letters

To put a message from a dead letter queue back into its original queue, settle it with `chunk.settle().redrive(id)`. It enters the original queue as a new message at the back, with a new message id, delivery count, and publish time.

A message without the `smq-original-queue` header throws `IllegalArgumentException`. If the original queue does not exist, smq throws `QueueNotFoundException` and applies nothing from that settlement. [ADR 0037](docs/adr/0037-redrive-is-a-settlement-of-a-dead-letter.md)

## Listeners

A listener pulls messages and calls your handler. Choose one of three kinds:

| Method | Handler | Settlement | Extends the lease |
| --- | --- | --- | --- |
| `listen` | One message, synchronous | ACK on normal return, NACK with the retry delay on an exception | Yes |
| `listenAsync` | One message, returns a `CompletionStage` | The same, after the stage completes | Yes |
| `listenChunks` | One chunk | Only the `Settlement` that the callback returns | No |

```java
try (var listener = queue.listen(ListenerOptions.defaults(), message -> process(message))) {
    // When the application shuts down, close waits for running handlers and settlements.
}
```

`ListenerOptions` sets the concurrency, the chunk size limit, the retry delay and its maximum, the lease duration, and the observer.

### Leases in listeners

`listen` and `listenAsync` extend the lease until the handler or the stage ends. If an extension fails, or another consumer has already taken the message, the result can be `STALE`. The observer also receives extension results through `onOutcomes`, possibly from another thread while the handler runs.

A handler that never ends keeps its message until the listener or the process ends. In a single active consumer queue, it blocks the whole queue. Set a timeout on every external call in a handler. [ADR 0034](docs/adr/0034-synchronous-listener-extends-leases.md)

`listenChunks` does not extend leases, so set a lease that is longer than your processing time. With a shorter lease, another consumer or another thread of the same listener can receive the same message before you finish.

### Retries

With `listen` and `listenAsync`, the retry delay doubles with each delivery and stops at the maximum retry delay. `ListenerOptions.defaults()` starts at 1 second and stops at 5 minutes. A constructor without a maximum retry delay uses a fixed delay.

A message that has used up its deliveries gets no delay, so it moves to the dead letter queue at once. In a normal queue, later messages overtake a delayed message. In a single active consumer queue, later messages wait until the delay ends, which keeps the order. [ADR 0030](docs/adr/0030-listener-retry-delay-grows-with-each-delivery.md)

If a retry cannot help, throw `RejectMessageException` from the handler of `listen` or `listenAsync`. An asynchronous handler can also complete its stage with this exception. The message goes to the dead letter queue without a retry. If the queue has no dead letter queue, the listener NACKs the message with the retry delay. [ADR 0032](docs/adr/0032-listener-rejects-a-message-by-exception.md)

### Threads

With `listenAsync`, a message that waits for its stage holds no OS thread, so you can set a high concurrency. Handlers and the observer run on platform threads that the listener creates when it needs them. A handler that blocks before it returns its stage holds one thread for that time. Such handlers need as many OS threads as the concurrency, and the listener can stop if the process reaches its thread limit.

If your application runs long CPU work on virtual threads, `listenAsync` stops during that work, so use `listen`. Lease extension for `listen` also stops during that time, and settling a message whose lease was being extended can wait. In such an application, set a lease longer than twice your processing time.

The thread that completes a stage does not wait for the settlement. Right after a stage completes, its message may not be settled yet. [ADR 0029](docs/adr/0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md)

### Failures

The observer's `onError` receives each failure with the queue name, the message ids, and the exception. If you set no observer, `ListenerObserver.logging()` writes a WARNING to `System.Logger`. The logger name is `io.github.ppzxc.smq.QueueListener`. If a worker ends because its queue was deleted or because of an unexpected error, the listener writes an ERROR log whatever observer you set. [ADR 0031](docs/adr/0031-listener-failures-are-logged-by-default.md)

If the storage fails during a pull, the listener tells the observer and pulls again after a short wait.

### Stop a listener

`close()` waits for running handlers and settlements. `stop()` only requests the stop and does not wait. Calling `close()` inside a callback does the same as `stop()`.

Inside the `CompletionStage` that an asynchronous handler returns, call `stop()`, for example `work.thenRun(listener::stop)`. If you call `close()` there, the stage and `close()` wait for each other and never end.

Closing the `Smq` also ends its listeners, without a notification. Messages in progress at that time cannot be settled and can be delivered again. `onError` reports this failure.

If you have a shutdown deadline, pass a timeout, for example `listener.close(Duration.ofSeconds(20))`. It returns `true` if everything ends in time. After the timeout, it stops lease extensions, interrupts the remaining handlers, and returns `false`.

- `listen` and `listenAsync` return a message that failed because of the interrupt to the queue without a delay.
- Messages of `listenChunks` are delivered again after their lease ends.
- After `false`, call it once more, for example `close(Duration.ofSeconds(1))`, before you close the `Smq`. This gives the listener time to return the messages.

A handler that ignores the interrupt keeps running and keeps the JVM alive. Its message is delivered again after the lease ends. `listenAsync` stops waiting for the stage and returns the message, so the same message can be delivered again while the stage still runs.

After `false`, a `close()` without a timeout waits until the remaining handlers end. try-with-resources also calls `close()`, so do not use it in this case. [ADR 0033](docs/adr/0033-listener-close-with-timeout-interrupts-handlers.md)

## Monitor queues

- `smq.queues()` returns the names of the declared queues, sorted by name.
- `queue.counts()` returns the number of `ready`, `leased`, and `delayed` messages. The numbers are approximate, because smq counts recorded state changes and does not check the clock. An expired lease or a finished delay appears in the counts after the next pull. [ADR 0018](docs/adr/0018-counts-is-an-approximation-from-recorded-transitions.md)
- `queue.oldestReadyPublishedAt()` returns the publish time of the first ready message, or an empty value if no message is ready. Subtract it from the current time to see how far consumption lags behind publishing. If the difference keeps growing, your consumers cannot keep up. This value also reflects expired leases and finished delays after the next pull. A message that was delayed or NACKed still counts from its first publish time.

## Take a snapshot

`smq.snapshot(target)` makes a consistent copy of a running SQLite file. It never overwrites an existing file. The in-memory storage does not support snapshots.

- smq copies the file in small steps and runs other operations between them. Those operations get slower but do not stop until the copy ends. `delete`, `purge`, and `close` wait during the copy.
- The copy can include operations that succeeded during the snapshot. It does not contain the contents of deleted messages. If you take it while `delete` or `purge` runs, it includes the messages that are not deleted yet.
- The target directory needs free space for two copies.
- smq can still be writing the copy after `close` returns. End the process only after `snapshot` returns.

[ADR 0039](docs/adr/0039-snapshot-copies-in-steps-and-runs-other-operations-between-them.md)

## Development

Run `./gradlew check` to verify the source. Design decisions are in the [ADRs](docs/adr/), written in Korean.

smq is available under the [MIT License](LICENSE).
