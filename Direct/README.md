# Direct Exchange

This folder is the Direct exchange demo for the `rabbitmq-direct` branch. It uses the official `RabbitMQ.Client` library and three .NET 10 console apps.

Read the repository root `README.md` first for the overall RabbitMQ architecture. This page explains Direct routing and how this demo proves it.

## What a Direct exchange does

A Direct exchange routes a message to every queue whose **binding key exactly matches** the message **routing key**.

- Match is exact and case-sensitive.
- `direct-email` matches `direct-email`.
- `direct-email` does not match `direct-billing`, `Direct-Email`, or `email`.
- If several queues share the same binding key, each of those queues receives a copy.
- If no binding matches, the message is unroutable.

Direct is the right choice when a message belongs to a named destination, such as email work versus billing work.

```text
                         DirectExchange
                    type = direct, durable
                              |
          routing key must equal binding key
                              |
              +---------------+---------------+
              |                               |
              v                               v
     binding key = direct-email      binding key = direct-billing
              |                               |
              v                               v
         EmailQueue                      BillingQueue
              |                               |
              v                               v
     Direct.EmailConsumer           Direct.BillingConsumer
```

## Demo topology

| Item | Value |
|---|---|
| Exchange | `DirectExchange` |
| Exchange type | Direct |
| Exchange durability | Durable |
| Email queue | `EmailQueue`, durable, non-exclusive |
| Email binding key | `direct-email` |
| Billing queue | `BillingQueue`, durable, non-exclusive |
| Billing binding key | `direct-billing` |
| Broker | `localhost:5672` |
| Credentials | `guest` / `guest` |

Queues are durable and non-exclusive because current RabbitMQ rejects transient non-exclusive queues by default.

## Projects

| Project | Role |
|---|---|
| `Direct.Producer` | Declares the Direct topology and publishes email and billing messages |
| `Direct.EmailConsumer` | Binds `EmailQueue` with `direct-email` and consumes that queue |
| `Direct.BillingConsumer` | Binds `BillingQueue` with `direct-billing` and consumes that queue |

Open `Direct.Producer/Direct.Producer.slnx` to load all three projects.

Each app uses one connection and one channel. That is enough: one channel can declare more than one queue, create more than one binding, and publish with more than one routing key.

## How the producer works

`Direct.Producer` connects to RabbitMQ, then:

1. Declares `DirectExchange` as a durable Direct exchange.
2. Declares durable `EmailQueue` and binds it with `direct-email`.
3. Declares durable `BillingQueue` and binds it with `direct-billing`.
4. Publishes 50 email messages with routing key `direct-email`.
5. Publishes 50 billing messages with routing key `direct-billing`.

The producer channel enables publisher confirmations. Each publish is also:

- **persistent** (`Persistent = true`), so the message can survive a broker restart when it is stored in a durable queue
- **mandatory**, so RabbitMQ returns the message if it cannot be routed to any queue

Persistence and `mandatory` are producer settings. Consumers do not set them.

## How the consumers work

Each consumer declares the same durable exchange and its own durable queue and binding. It then consumes from the **queue name**, not from the routing key.

- `Direct.EmailConsumer` consumes `EmailQueue`
- `Direct.BillingConsumer` consumes `BillingQueue`

Both consumers use manual acknowledgement:

- `autoAck: false`
- `BasicAckAsync` after the message is printed
- `BasicNackAsync` with `requeue: false` if processing throws

With `requeue: false` and no dead-letter exchange, a failed message is discarded. That is acceptable for this learning demo.

The routing key is used when the queue is **bound**. After the message is in the queue, the consumer only needs the queue name.

## Prerequisites

- .NET 10 SDK
- RabbitMQ running locally on port `5672`
- Management UI available at [http://localhost:15672](http://localhost:15672) if you want to inspect exchanges, queues, and bindings

If an earlier run created `DirectExchange`, `EmailQueue`, or `BillingQueue` with different durability flags, delete those objects in the management UI before running this demo. RabbitMQ rejects a redeclare whose durable flag does not match the existing object.

## How to run

Start the consumers first, then the producer.

From the `Direct` folder:

```powershell
dotnet run --project Direct.Consumer/Direct.EmailConsumer.csproj
```

```powershell
dotnet run --project Direct.BillingConsumer/Direct.BillingConsumer.csproj
```

```powershell
dotnet run --project Direct.Producer/Direct.Producer.csproj
```

Leave both consumer windows open. Stop a consumer with Enter.

## Expected result

The producer prints 50 email sends and 50 billing sends.

The email consumer prints only messages like:

```text
Received message - RabbitMq Direct Exchange for Email - Message 0
```

The billing consumer prints only messages like:

```text
Received message - RabbitMq Direct Exchange for Billing - Message 0
```

Email messages must not appear in the billing window. Billing messages must not appear in the email window. That split is the Direct routing proof: delivery happens only when the routing key equals the binding key.

In the management UI you should see:

- exchange `DirectExchange` of type `direct`
- queue `EmailQueue` bound with `direct-email`
- queue `BillingQueue` bound with `direct-billing`

## What this demo does not cover

- Fanout, Topic, and Headers exchanges
- Dead-letter queues
- Retry with backoff
- MassTransit

Those belong to later branches. The next exchange type is Fanout, where the routing key is ignored and one publish is copied to every bound queue.
