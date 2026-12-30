# smq

English | [한국어](README.ko.md)

smq is a Java 25 work queue that runs inside your JVM. A separate broker is not necessary. smq keeps messages in SQLite and delivers them in chunks. It supports ACK, NACK, delayed retries, and dead letter queues. To use an in-memory queue, open it with `Smq.inMemory().open()`.

## Quick start

You need JDK 25 and the `io.github.ppzxc:smq` dependency. For the latest version and the installation instructions, refer to [Maven Central](https://central.sonatype.com/artifact/io.github.ppzxc/smq).

If you use SQLite, start the JVM with `--enable-native-access=ALL-UNNAMED`. On the module path, use `--enable-native-access=org.xerial.sqlitejdbc`.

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

## Conditions for operation

These conditions apply to the development branch. For a released version, read the README at the tag of that version. Refer to the [GitHub tags](https://github.com/ppzxc/smq/tags).

- **Delivery** is at-least-once. When a lease expires, smq can deliver the same message again. Thus, make your consumer idempotent.
- **The SQLite file** must be on a local file system on Linux or Windows. Open the file only one time, from one JVM. If you open a file that is already open, smq throws `StorageLockedException`. [ADR 0012](docs/adr/0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md)
- **Durability** applies only to a process crash. If the process stops, smq keeps each successful publish and settlement. After a power failure or an OS failure, you can lose the most recent commits. smq gives no guarantee for that condition. [ADR 0027](docs/adr/0027-durability-is-fixed-to-process-crash.md)

## Declare queues and set options

If you declare a queue again with the same name and the same options, nothing changes. If the options are different, smq throws `QueueDeclarationConflictException`. To open a declared queue, use `smq.queue(name)`. To delete a queue, use `smq.delete(name)`.

Set these limits and behaviors in `QueueOptions`:

- `maxDeliveries(limit, deadLetterQueue)` sets the delivery limit. If a message has no deliveries left, the next pull moves it to the dead letter queue. The default is no limit. If you set a limit, you must also give a dead letter queue. [ADR 0001](docs/adr/0001-no-default-delivery-limit.md)
- `deadLetterQueue(name)` sets the queue that receives rejected messages. A moved message has `smq-` headers. They give its original queue, its original message id, and the cause of the move.
- `singleActiveConsumer(true)` leases only one chunk at a time. Use it when the sequence of messages is important. A delayed message also holds all the messages behind it until the delay ends.
- `maxMessages(limit)` sets the maximum number of messages in the queue. The number includes leased messages and delayed messages. The default is no limit. [ADR 0038](docs/adr/0038-a-full-queue-refuses-publishes.md)

If the queue does not have space for all the messages of a publish, smq throws `QueueFullException` and keeps none of them. Concurrent publishes can go above the limit. The excess is not more than the number of messages in one commit. A move to a dead letter queue and a redrive ignore the limit.

### Change options

`smq.alter(name, options)` changes the delivery limit, the dead letter queue, and the message limit. It keeps the messages.

- The new options apply to each open handle from its next publish, pull, or settlement. The `options()` method of that handle continues to return the values from when you opened it.
- If you decrease the delivery limit, some messages can have no deliveries left. The next pull moves them to the dead letter queue.
- A delayed message moves after its delay ends. A leased message moves after its lease ends.
- You cannot change `singleActiveConsumer`. smq refuses a change that makes a cycle of dead letter queues.
- If your startup code declares the queue, change the options there also. A declaration with the old options causes a conflict.

Refer to [ADR 0035](docs/adr/0035-queue-options-change-only-through-alter.md).

### Delete or purge a queue

`smq.delete(name)` removes the queue first and then deletes its messages in parts. For a large queue, this takes a long time. During this time, you can use other queues, and you can declare the same name again. If the deletion stops before it is complete, smq deletes the remaining messages when you next open the storage.

`queue.purge()` keeps the queue and deletes only its messages. It deletes all messages that were in the queue when the purge started. This includes leased messages and delayed messages. It returns the number of deleted messages.

If you settle a purged message, the result is `STALE`. A purge is not atomic. Thus, after an exception, smq can have deleted only some of the messages. Refer to [ADR 0036](docs/adr/0036-queue-deletion-hides-the-queue-then-removes-messages-in-parts.md).

## Publish

To add headers to an `OutgoingMessage`, use `withHeaders`. To add a delay, use `withDelay`. `publish(List<OutgoingMessage>)` publishes the full batch at one time.

## Settle messages and extend leases

`queue.pull(max, wait)` leases a chunk. To set a different lease duration, use `queue.pull(max, wait, leaseDuration)`. All messages in a chunk have one lease.

One settlement can give a different result to each message in a chunk. Make the settlement with `chunk.settle().ack(id).nack(retryId, Duration.ofSeconds(5)).reject(badId).build()`. Then apply it with `queue.settle(settlement)`. smq applies all results of a settlement together.

`queue.settle(...)` returns an `Outcome` for each message. If a message is already settled, the outcome is `STALE`, not a failure. The outcome is also `STALE` if a different lease now holds the message.

After a NACK without a delay, the message is immediately available again. After a NACK with a delay, you cannot pull the message before the given time. In a `singleActiveConsumer(true)` queue, the messages behind it also wait until the delay ends.

The in-memory storage has one sequence exception, in this condition:

1. A message is delayed.
2. You pull a different message.
3. You NACK the pulled message without a delay.

The in-memory storage does not move the pulled message to the front. Thus, the next pull can first select the message that was delayed.

If your work needs more time than the lease duration, extend the lease with `queue.extend(chunk, leaseDuration)`.

### Redrive dead letters

A redrive puts a message from a dead letter queue back into its original queue. To redrive a message, settle it with `chunk.settle().redrive(id)`. The message goes to the back of the original queue as a new message. It gets a new message id, delivery count, and publish time.

If a message has no `smq-original-queue` header, smq throws `IllegalArgumentException`. If the original queue does not exist, smq throws `QueueNotFoundException` and applies no part of that settlement. Refer to [ADR 0037](docs/adr/0037-redrive-is-a-settlement-of-a-dead-letter.md).

## Listeners

A listener pulls messages and calls your handler. Select one of these three types:

| Method | Handler | Settlement | Extends the lease |
| --- | --- | --- | --- |
| `listen` | One message, synchronous | ACK after a normal return. NACK with the retry delay after an exception. | Yes |
| `listenAsync` | One message, returns a `CompletionStage` | The same as `listen`, after the stage completes | Yes |
| `listenChunks` | One chunk | Only the `Settlement` that the callback returns | No |

```java
try (var listener = queue.listen(ListenerOptions.defaults(), message -> process(message))) {
    // When the application shuts down, close waits for running handlers and settlements.
}
```

`ListenerOptions` sets the concurrency, the maximum chunk size, the lease duration, and the observer. It also sets the retry delay and its maximum.

### Leases in listeners

`listen` and `listenAsync` extend the lease until the handler or the stage ends. The result can be `STALE` if an extension fails, or if a different consumer has the message. The observer also receives extension results through `onOutcomes`. These calls can come from a different thread while the handler operates.

If a handler never ends, it keeps its message until the listener or the process ends. In a single active consumer queue, that handler stops the full queue. Set a timeout on each external call in a handler. Refer to [ADR 0034](docs/adr/0034-synchronous-listener-extends-leases.md).

`listenChunks` does not extend leases. Set a lease duration that is longer than your processing time. If the lease is shorter, you can receive the same message again before you finish. A different consumer, or a different thread of the same listener, can receive it.

### Retries

With `listen` and `listenAsync`, the retry delay doubles after each delivery, up to the maximum retry delay. `ListenerOptions.defaults()` starts at 1 second and has a maximum of 5 minutes. A constructor without a maximum retry delay uses a constant delay.

If a message has no deliveries left, it gets no delay. Thus, it moves to the dead letter queue immediately. In a normal queue, later messages can go before a delayed message. In a single active consumer queue, later messages wait until the delay ends. This keeps the sequence. Refer to [ADR 0030](docs/adr/0030-listener-retry-delay-grows-with-each-delivery.md).

If a retry cannot help, throw `RejectMessageException` from the handler of `listen` or `listenAsync`. An asynchronous handler can also complete its stage with this exception. The message goes to the dead letter queue without a retry. If the queue has no dead letter queue, the listener sends a NACK with the retry delay. Refer to [ADR 0032](docs/adr/0032-listener-rejects-a-message-by-exception.md).

### Threads

With `listenAsync`, a message that waits for its stage holds no OS thread. Thus, you can set a high concurrency. The handlers and the observer operate on platform threads. The listener makes these threads when it needs them.

If a handler blocks before it returns its stage, it holds one thread during that time. Such handlers need as many OS threads as the concurrency value. If the process reaches its thread limit, the listener can stop.

If your application does long CPU work on virtual threads, use `listen`. During that work, `listenAsync` stops. The lease extension of `listen` also stops during that time. A settlement of a message can wait if smq was in the middle of a lease extension for it. In such an application, set a lease duration that is longer than two times your processing time.

The thread that completes a stage does not wait for the settlement. Immediately after a stage completes, its message can be unsettled. Refer to [ADR 0029](docs/adr/0029-async-listeners-use-virtual-threads-and-idle-workers-share-one-pull.md).

### Failures

The `onError` method of the observer receives each failure with the queue name, the message ids, and the exception. If you set no observer, `ListenerObserver.logging()` writes a WARNING to `System.Logger`. The logger name is `io.github.ppzxc.smq.QueueListener`.

A worker can end because its queue was deleted, or because of an unexpected error. Then the listener writes an ERROR log. The observer that you set does not change this. Refer to [ADR 0031](docs/adr/0031-listener-failures-are-logged-by-default.md).

If the storage fails during a pull, the listener tells the observer and pulls again after a short time.

### Stop a listener

`close()` waits for the handlers and settlements in progress. `stop()` only requests a stop and does not wait. In a callback, `close()` does the same as `stop()`.

In the `CompletionStage` that an asynchronous handler returns, call `stop()`. An example is `work.thenRun(listener::stop)`. Do not call `close()` there. If you do, the stage and `close()` wait for each other and never end.

If you close the `Smq`, its listeners also stop, without a notification. You cannot settle the messages that are in progress at that time, and smq can deliver them again. `onError` reports this failure.

If you have a time limit for shutdown, give a timeout, for example `listener.close(Duration.ofSeconds(20))`. It returns `true` if all work ends in time. After the timeout, it does these steps:

1. It stops the lease extensions.
2. It interrupts the remaining handlers.
3. It returns `false`.

If the interrupt causes a message to fail, `listen` and `listenAsync` return the message to the queue without a delay. For `listenChunks`, smq delivers the messages again after their lease ends.

If the result is `false`, do this step before you close the `Smq`: call `close` again with a short timeout, for example `close(Duration.ofSeconds(1))`. This gives the listener time to return the messages.

If a handler ignores the interrupt, it continues to operate and prevents the JVM exit. smq delivers its message again after the lease ends. `listenAsync` does not wait for the stage and returns the message. Thus, smq can deliver the same message again while the stage is in operation.

After a `false` result, a `close()` without a timeout waits until the remaining handlers end. try-with-resources also calls `close()`. Thus, do not use try-with-resources in this condition. Refer to [ADR 0033](docs/adr/0033-listener-close-with-timeout-interrupts-handlers.md).

## Monitor queues

- `smq.queues()` returns the names of the declared queues, sorted by name.
- `queue.counts()` returns the number of `ready`, `leased`, and `delayed` messages.
- `queue.oldestReadyPublishedAt()` returns the publish time of the first ready message. If no message is ready, the value is empty.

The counts are approximate, because smq counts recorded state changes and does not read the clock. The counts include an expired lease or an ended delay only after the next pull. Refer to [ADR 0018](docs/adr/0018-counts-is-an-approximation-from-recorded-transitions.md).

To find how late consumption is, subtract `oldestReadyPublishedAt()` from the current time. If the difference continues to increase, your consumers are slower than your publishers. This value also includes expired leases and ended delays only after the next pull. For a delayed or NACKed message, the value is its first publish time.

## Make a snapshot

`smq.snapshot(target)` makes a consistent copy of a SQLite file that is in use. It does not overwrite an existing file. The in-memory storage does not support snapshots.

The target directory must have free space for two copies.

smq copies the file in small steps and does other operations between these steps. These operations become slower, but they do not wait for the full copy. `delete`, `purge`, and `close` wait during the copy.

The copy can include operations that succeeded during the snapshot. It does not contain the contents of deleted messages. If you make the copy during a `delete` or `purge`, it includes the messages that are not deleted yet.

After `close` returns, smq can continue to write the copy. End the process only after `snapshot` returns. Refer to [ADR 0039](docs/adr/0039-snapshot-copies-in-steps-and-runs-other-operations-between-them.md).

## Development

To verify the source, run `./gradlew check`. The [ADRs](docs/adr/), written in Korean, record the design decisions.

The [MIT License](LICENSE) applies to smq.
