# Reliability Patterns

This folder is the reliability demo for the `rabbitmq-reliability` branch. It uses the official `RabbitMQ.Client` library and four .NET 10 console apps.

Read the repository root `README.md` first for the overall RabbitMQ architecture. This page explains retry, dead-letter queues, and competing consumers, and how this demo proves them.

## What this demo covers

The earlier branches showed how Direct, Fanout, Topic, and Headers exchanges route messages. This branch keeps a Direct exchange and adds delivery reliability:

| Pattern | Meaning in this demo |
|---|---|
| Manual acknowledgement | The consumer ACKs only after it finishes processing. |
| Retry with backoff | A transient failure is tried again, with a delay, up to a limit. |
| Dead-letter queue | A permanent failure, or a retry that ran out of attempts, is moved to a separate queue. |
| Competing consumers | Two consumers share `order-queue`. Each message is processed by only one of them. |

Two failure types are used on purpose:

- **Permanent failure.** The order is invalid, for example an empty name or description. Retrying will not help. The consumer NACKs with `requeue: false`, and RabbitMQ dead-letters the message.
- **Transient failure.** The order looks valid, but processing fails for now. This demo treats every `orderId` divisible by 4 as a transient failure. The consumer retries, then dead-letters the message if the retries are exhausted.

```text
                         reliability-exchange
                         type = direct, durable
                         routing key = reliability-order-route
                                      |
                                      v
                                 order-queue
                    x-dead-letter-exchange = dead-letter-exchange
                                      |
                 +--------------------+--------------------+
                 |                                         |
                 v                                         v
        OrdersConsumer                          SecondOrdersConsumer
        competing consumers on the same queue
                 |
                 |  NACK requeue:false
                 |  after invalid order or exhausted retries
                 v
                      dead-letter-exchange
                      type = fanout, durable
                                      |
                                      v
                             dead-letter-queue
                                      |
                                      v
                           DeadLetterQueue consumer
```

## Demo topology

| Item | Value |
|---|---|
| Main exchange | `reliability-exchange` |
| Main exchange type | Direct |
| Routing key | `reliability-order-route` |
| Order queue | `order-queue`, durable, non-exclusive |
| Order queue argument | `x-dead-letter-exchange` = `dead-letter-exchange` |
| Dead-letter exchange | `dead-letter-exchange` |
| Dead-letter exchange type | Fanout |
| Dead-letter queue | `dead-letter-queue`, durable, non-exclusive |
| Broker | `localhost:5672` |
| Credentials | `guest` / `guest` |

Queues are durable and non-exclusive because current RabbitMQ rejects transient non-exclusive queues by default. `exclusive: false` must be passed explicitly. The `RabbitMQ.Client` convenience overload defaults `exclusive` to `true`, and an exclusive queue cannot be shared by the producer and both consumers.

The dead-letter exchange is Fanout so every dead-lettered message reaches `dead-letter-queue`. Fanout ignores the routing key, so the dead-letter queue is bound with an empty key.

## Projects

| Project | Role |
|---|---|
| `Reliability.OrdersProducer` | Declares the topology and publishes `Order` messages |
| `Reliability.OrdersConsumer` | Consumes `order-queue`, retries transient failures, dead-letters permanent failures |
| `Reliability.SecondOrdersConsumer` | Second competing consumer on the same `order-queue` |
| `Reliability.DeadLetterQueue` | Consumes `dead-letter-queue` and prints failed orders |

Open `Reliability.OrdersProducer/Reliability.OrdersProducer.slnx` to load all four projects.

Each app uses one connection and one channel.

## Topology ownership

Every app declares the objects it needs, so start order is flexible as long as the consumers are running before you inspect the result:

- The **producer** declares both exchanges, `order-queue` with the dead-letter argument, the binding, and then publishes.
- Each **order consumer** declares the same exchanges, the same `order-queue` arguments, the same binding, and consumes `order-queue`.
- The **dead-letter consumer** declares the Fanout dead-letter exchange, `dead-letter-queue`, binds that queue, and consumes it.

`order-queue` must be declared with the same arguments in every app. If one app adds or removes `x-dead-letter-exchange`, RabbitMQ rejects the next declare with `PRECONDITION_FAILED`.

Start the dead-letter consumer before the producer publishes. If a message is dead-lettered while `dead-letter-queue` is unbound, RabbitMQ has nowhere to put it.

## How the producer works

`Reliability.OrdersProducer` connects to RabbitMQ, then:

1. Declares `reliability-exchange` as a durable Direct exchange.
2. Declares `dead-letter-exchange` as a durable Fanout exchange.
3. Declares durable `order-queue` with `x-dead-letter-exchange`.
4. Binds `order-queue` with routing key `reliability-order-route`.
5. Publishes ten valid orders, then two invalid orders.

Published messages:

| Order | Why it is sent |
|---|---|
| `orderId` 0 through 9 | Valid orders. Ids 0, 4, and 8 fail transiently in the consumer. |
| `orderId` 99, empty `orderName` | Permanent validation failure |
| `orderId` 100, empty `description` | Permanent validation failure |

Each `Order` is serialized to JSON and published as UTF-8 bytes.

The producer channel enables publisher confirmations. Each publish is also:

- **persistent** (`Persistent = true`)
- **mandatory**, so RabbitMQ returns the message if it cannot be routed to any queue
- sent with `ContentType = application/json`
- sent with header `x-retry-count = 0`

`x-retry-count` is a **message header**. It travels with each delivery and is increased on retry. It is not a queue argument.

## How the order consumers work

Both order consumers use the same processing rules. They consume from `order-queue` with `autoAck: false`.

For each delivery the consumer:

1. Reads `x-retry-count` from the message headers.
2. Deserializes the JSON body to `Order`.
3. If the order is null, or `orderName` or `description` is empty, prints an invalid-order message and NACKs with `requeue: false`.
4. If `orderId` is divisible by 4, throws a transient error.
5. Otherwise prints `Processed order {id}` and ACKs.

On a transient error the consumer checks `retryCount < maxRetries`, where `maxRetries` is `2`:

| Delivery | `x-retry-count` | Action on failure |
|---|---|---|
| First | `0` | Wait 1 second, republish with count `1`, ACK the original |
| Second | `1` | Wait 2 seconds, republish with count `2`, ACK the original |
| Third | `2` | Retries exhausted, NACK with `requeue: false` |

The wait is `2^retryCount` seconds. The consumer republishes to `reliability-exchange` with the same routing key, persistent JSON body, and the updated `x-retry-count` header. The consumer channel enables publisher confirmations because retry republishes from the consumer.

`retryCount < maxRetries` is used because the header starts at `0`. With `maxRetries = 2`, the message is processed three times and retried twice.

A retry is republished onto the same queue, so either competing consumer can pick up the next attempt.

## How the dead-letter consumer works

`Reliability.DeadLetterQueue` declares Fanout `dead-letter-exchange`, durable `dead-letter-queue`, binds with an empty routing key, and consumes with manual acknowledgement.

It prints:

```text
Received order with orderId {id} in dead letter exchange
```

Then it ACKs. This consumer is the holding place for messages that should not return to `order-queue`.

## Competing consumers

`Reliability.OrdersConsumer` and `Reliability.SecondOrdersConsumer` both consume `order-queue`. RabbitMQ delivers each message to only one of them.

Successful orders 1, 2, 3, 5, 6, 7, and 9 are therefore split across the two windows. The same successful order must not appear in both. The split does not have to be even. A consumer waiting in retry delay can leave more of the remaining work to the other consumer.

This is different from Fanout. Fanout copies one message to every bound queue. Competing consumers share one queue.

## Prerequisites

- .NET 10 SDK
- RabbitMQ running locally on port `5672`
- Management UI available at [http://localhost:15672](http://localhost:15672) if you want to inspect exchanges, queues, and bindings

If `order-queue` already exists with different arguments, durability, or exclusive flags, delete it and run the apps again.

## How to run

Start the consumers first, then the producer. Leave the consumer windows open.

From the `Reliability` folder:

```powershell
dotnet run --project Reliability.DeadLetterQueue/Reliability.DeadLetterQueue.csproj
```

```powershell
dotnet run --project Reliability.OrdersConsumer/Reliability.OrdersConsumer.csproj
```

```powershell
dotnet run --project Reliability.SecondOrdersConsumer/Reliability.SecondOrdersConsumer.csproj
```

```powershell
dotnet run --project Reliability.OrdersProducer/Reliability.OrdersProducer.csproj
```

Stop a consumer with Enter.

## Expected result

The producer prints that orders 0 through 9 were sent, then the two invalid orders.

Across the two order-consumer windows:

- Orders 1, 2, 3, 5, 6, 7, and 9 print `Processed order {id}` once in total.
- Orders 0, 4, and 8 print transient errors and retry logs, for example `Retry - 0/2` and `Retry - 1/2`, then `Retries exhausted. Sending to dead letter exchange`.
- Orders 99 and 100 print `Invalid order {id}. Sending to dead letter exchange`.

The dead-letter consumer prints orders `0`, `4`, `8`, `99`, and `100`.

Retry logs can interleave, because a consumer can receive another message while it is waiting to republish. That does not change the retry count on each message.

## Common errors

```text
RESOURCE_LOCKED - cannot obtain exclusive access to locked queue 'order-queue'
```

A queue was declared as exclusive. Pass `exclusive: false` on every `QueueDeclareAsync` call, stop the apps, and run again.

```text
PRECONDITION_FAILED - inequivalent arg 'x-dead-letter-exchange'
```

`order-queue` already exists with different arguments. Delete the queue in the management UI, then start the apps again.

```text
RabbitMQ.Client.Exceptions.PublishReturnException: 312 NO_ROUTE
```

The producer published with `mandatory: true` while `order-queue` was not bound to `reliability-exchange`. Confirm the binding, then publish again.

## What this demo does not cover

- Retry queues with TTL and dead-lettering back to the main queue
- MassTransit retry and delayed redelivery
- Idempotent consumers

MassTransit is planned after this reliability stage. It will apply the same retry and dead-letter ideas through library policies instead of manual republish.
