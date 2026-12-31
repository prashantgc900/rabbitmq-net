# Topic Exchange

This folder is the Topic exchange demo for the `rabbitmq-topic` branch. It uses the official `RabbitMQ.Client` library and four .NET 10 console apps.

Read the repository root `README.md` first for the overall RabbitMQ architecture. This page explains Topic routing and how this demo proves it.

## What a Topic exchange does

A Topic exchange routes messages by **pattern matching** on dotted routing keys.

The producer publishes a concrete key, such as `order.created`. A queue binds with either an exact key or a pattern.

Wildcards belong in the **binding key**:

| Wildcard | Meaning | Example |
|---|---|---|
| `*` | Exactly one word | `order.*` matches `order.created` and `order.paid` |
| `#` | Zero or more words | `order.#` matches `order`, `order.created`, and `order.eu.created` |

Rules used by this demo:

- Words are separated by `.`.
- Matching is case-sensitive.
- `order.*` matches `order.created`. It does not match `order.eu.created`, because that key has three words.
- `order.#` matches both `order.created` and `order.eu.created`.
- A binding with no wildcard is an exact match, which is Direct-style routing.
- A binding of `#` matches every routing key, which is Fanout-style routing.

Topic is the exchange type most microservice event buses use, because event names naturally look like `order.created` and `payment.accepted`.

```text
                         TopicExchange
                    type = topic, durable
                              |
        +---------------------+---------------------+
        |                     |                     |
        v                     v                     v
 binding = order.*     binding = order.#     binding = payment.#
        |                     |                     |
        v                     v                     v
   OrderQueue           AllOrderQueue          PaymentQueue
        |                     |                     |
        v                     v                     v
 Topic.OrderConsumer  Topic.AllOrderConsumer  Topic.PaymentConsumer
```

## Demo topology

| Item | Value |
|---|---|
| Exchange | `TopicExchange` |
| Exchange type | Topic |
| Exchange durability | Durable |
| Order queue | `OrderQueue`, durable, non-exclusive, bound to `order.*` |
| All-order queue | `AllOrderQueue`, durable, non-exclusive, bound to `order.#` |
| Payment queue | `PaymentQueue`, durable, non-exclusive |
| Producer payment binding | `payment.#` |
| Payment consumer binding | `payment.*` |
| Broker | `localhost:5672` |
| Credentials | `guest` / `guest` |

Queues are durable and non-exclusive because current RabbitMQ rejects transient non-exclusive queues by default.

The producer binds `PaymentQueue` with `payment.#`. The payment consumer binds the same queue with `payment.*`. Bindings are additive, so `PaymentQueue` ends up with both patterns. For the payment keys in this demo, both patterns match the same messages, because every payment key has exactly two words.

## Projects

| Project | Role |
|---|---|
| `Topic.Producer` | Declares the Topic topology and publishes order and payment messages |
| `Topic.OrderConsumer` | Consumes `OrderQueue` |
| `Topic.AllOrderConsumer` | Consumes `AllOrderQueue` |
| `Topic.PaymentConsumer` | Consumes `PaymentQueue` |

Open `Topic.Producer/Topic.Producer.slnx` to load all four projects.

Each app uses one connection and one channel.

## How the producer works

`Topic.Producer` connects to RabbitMQ, then:

1. Declares `TopicExchange` as a durable Topic exchange.
2. Declares the three durable queues.
3. Binds `OrderQueue` to `order.*`.
4. Binds `AllOrderQueue` to `order.#`.
5. Binds `PaymentQueue` to `payment.#`.
6. Publishes nine messages with concrete routing keys.

Published messages:

| Routing key | Body |
|---|---|
| `order.created` | `Order Created` |
| `order.updated` | `Order updated` |
| `order.deleted` | `Order Deleted` |
| `order.eu.created` | `EU Order Created` |
| `order.eu.updated` | `EU Order updated` |
| `order.eu.deleted` | `EU Order Deleted` |
| `payment.created` | `Payment Created` |
| `payment.accepted` | `Payment Accepted` |
| `payment.declined` | `Payment Declined` |

The producer channel enables publisher confirmations. Each publish is also:

- **persistent** (`Persistent = true`)
- **mandatory**, so RabbitMQ returns the message if it cannot be routed to any queue

The producer publishes concrete keys. It does not publish `*` or `#`.

## How the consumers work

Each consumer declares the same durable Topic exchange, declares its own queue, binds that queue, and consumes from the **queue name**.

| Consumer | Queue | Binding key |
|---|---|---|
| `Topic.OrderConsumer` | `OrderQueue` | `order.*` |
| `Topic.AllOrderConsumer` | `AllOrderQueue` | `order.#` |
| `Topic.PaymentConsumer` | `PaymentQueue` | `payment.*` |

All consumers use manual acknowledgement:

- `autoAck: false`
- `BasicAckAsync` after the message is printed
- `BasicNackAsync` with `requeue: false` if processing throws

With `requeue: false` and no dead-letter exchange, a failed message is discarded. That is acceptable for this learning demo.

## Match table

| Publish key | `OrderQueue` (`order.*`) | `AllOrderQueue` (`order.#`) | `PaymentQueue` |
|---|---|---|---|
| `order.created` | yes | yes | no |
| `order.updated` | yes | yes | no |
| `order.deleted` | yes | yes | no |
| `order.eu.created` | no | yes | no |
| `order.eu.updated` | no | yes | no |
| `order.eu.deleted` | no | yes | no |
| `payment.created` | no | no | yes |
| `payment.accepted` | no | no | yes |
| `payment.declined` | no | no | yes |

That table is the Topic lesson:

- one-level order events reach both order consumers
- `order.eu.*` events reach only `AllOrderQueue`, because `*` cannot match the extra word `eu`
- payment events reach only `PaymentQueue`

## Prerequisites

- .NET 10 SDK
- RabbitMQ running locally on port `5672`
- Management UI available at [http://localhost:15672](http://localhost:15672) if you want to inspect exchanges, queues, and bindings

If an earlier run bound `OrderQueue` to `order.#`, remove that leftover binding in the management UI. Bindings are additive. A new `order.*` bind does not delete an old `order.#` bind.

If `TopicExchange` or the queues were created with different type or durability flags, delete those objects and run the apps again.

## How to run

Start the consumers first, then the producer. Leave the consumer windows open.

From the `Topic` folder:

```powershell
dotnet run --project Topic.OrderConsumer/Topic.OrderConsumer.csproj
```

```powershell
dotnet run --project AllOrderConsumer/Topic.AllOrderConsumer.csproj
```

```powershell
dotnet run --project Topic.PaymentConsumer/Topic.PaymentConsumer.csproj
```

```powershell
dotnet run --project Topic.Producer/Topic.Producer.csproj
```

Stop a consumer with Enter.

## Expected result

The order consumer prints 3 messages:

```text
Received message - Order Created
Received message - Order updated
Received message - Order Deleted
```

The all-order consumer prints 6 messages: the three one-level order events plus:

```text
Received message - EU Order Created
Received message - EU Order updated
Received message - EU Order Deleted
```

The payment consumer prints 3 messages:

```text
Received message - Payment Created
Received message - Payment Accepted
Received message - Payment Declined
```

`order.eu.*` messages must not appear in the order consumer. Payment messages must not appear in either order consumer. That split is the Topic routing proof.

## What this demo does not cover

- Direct, Fanout, and Headers exchanges
- Dead-letter queues
- Retry with backoff
- MassTransit

The previous branches covered Direct and Fanout. The next exchange type is Headers, where routing uses message headers instead of routing keys.
