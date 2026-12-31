# Fanout Exchange

This folder is the Fanout exchange demo for the `rabbitmq-fanout` branch. It uses the official `RabbitMQ.Client` library and three .NET 10 console apps.

Read the repository root `README.md` first for the overall RabbitMQ architecture. This page explains Fanout routing and how this demo proves it.

## What a Fanout exchange does

A Fanout exchange routes a copy of a message to **every queue bound to the exchange**. It ignores the routing key.

- Every currently bound queue receives its own copy.
- Binding keys and routing keys are not used for the routing decision.
- If no queue is bound, the message is unroutable.

Fanout is the right choice when every interested consumer needs the same event, such as a broadcast notification or cache invalidation.

```text
                         FanoutExchange
                    type = fanout, durable
                    routing key ignored
                              |
              +---------------+---------------+
              |                               |
              v                               v
       Consumer1Queue                  Consumer2Queue
              |                               |
              v                               v
      Fanout.Consumer1                Fanout.Consumer2
```

One publish becomes two deliveries: one for each bound queue.

## Demo topology

| Item | Value |
|---|---|
| Exchange | `FanoutExchange` |
| Exchange type | Fanout |
| Exchange durability | Durable |
| Consumer 1 queue | `Consumer1Queue`, durable, non-exclusive |
| Consumer 2 queue | `Consumer2Queue`, durable, non-exclusive |
| Binding key | Empty string. Fanout ignores it. |
| Publish routing key | Empty string. Fanout ignores it. |
| Broker | `localhost:5672` |
| Credentials | `guest` / `guest` |

Queues are durable and non-exclusive because current RabbitMQ rejects transient non-exclusive queues by default.

## Projects

| Project | Role |
|---|---|
| `Fanout.Producer` | Declares the Fanout exchange and publishes messages |
| `Fanout.Consumer1` | Declares `Consumer1Queue`, binds it, and consumes it |
| `Fanout.Consumer2` | Declares `Consumer2Queue`, binds it, and consumes it |

Open `Fanout.Producer/Fanout.Producer.slnx` to load all three projects.

Each app uses one connection and one channel.

## Topology ownership

This demo splits responsibility:

- The **producer** declares only the exchange and publishes.
- Each **consumer** declares the same exchange, declares its own queue, binds that queue, and consumes.

The producer does not need to know the consumer queue names. The consumers must be running, and their bindings must exist, before the producer publishes.

## How the producer works

`Fanout.Producer` connects to RabbitMQ, then:

1. Declares `FanoutExchange` as a durable Fanout exchange.
2. Publishes 50 messages with an empty routing key.

The producer channel enables publisher confirmations. Each publish is also:

- **persistent** (`Persistent = true`), so the message can survive a broker restart when it is stored in a durable queue
- **mandatory**, so RabbitMQ returns the message if it cannot be routed to any queue

Persistence and `mandatory` are producer settings. Consumers do not set them.

Because `mandatory` is `true`, a publish with no bound queue fails with `312 NO_ROUTE`. That is expected if the producer starts before the consumers.

## How the consumers work

Each consumer:

1. Declares durable `FanoutExchange`.
2. Declares its own durable queue.
3. Binds that queue to `FanoutExchange`.
4. Consumes from the **queue name**.

Both consumers use manual acknowledgement:

- `autoAck: false`
- `BasicAckAsync` after the message is printed
- `BasicNackAsync` with `requeue: false` if processing throws

With `requeue: false` and no dead-letter exchange, a failed message is discarded. That is acceptable for this learning demo.

The empty binding key is only a placeholder. Fanout delivers to the queue because the queue is bound, not because a key matched.

## Prerequisites

- .NET 10 SDK
- RabbitMQ running locally on port `5672`
- Management UI available at [http://localhost:15672](http://localhost:15672) if you want to inspect exchanges, queues, and bindings

If an earlier run created `FanoutExchange` as Direct, or created the queues with different durability flags, delete those objects in the management UI before running this demo. RabbitMQ rejects a redeclare whose type or durable flag does not match the existing object.

## How to run

Start the consumers first, then the producer. Leave both consumer windows open.

From the `Fanout` folder:

```powershell
dotnet run --project Fanout.Consumer1/Fanout.Consumer1.csproj
```

```powershell
dotnet run --project Fanout.Consumer2/Fanout.Consumer2.csproj
```

```powershell
dotnet run --project Fanout.Producer/Fanout.Producer.csproj
```

Stop a consumer with Enter.

## Expected result

The producer prints 50 sends.

Both consumers print the same messages, for example:

```text
Received message - RabbitMq Fanout Exchange - Message 0
```

`Fanout.Consumer1` and `Fanout.Consumer2` should each print all 50 messages. That is the Fanout routing proof: one publish is copied to every bound queue.

In the management UI you should see:

- exchange `FanoutExchange` of type `fanout`
- queue `Consumer1Queue` bound to `FanoutExchange`
- queue `Consumer2Queue` bound to `FanoutExchange`

## Common error

```text
RabbitMQ.Client.Exceptions.PublishReturnException: 312 NO_ROUTE Exchange: FanoutExchange Routing Key:
```

This means the producer published with `mandatory: true` while no queue was bound. Start both consumers first, confirm the bindings in the management UI, then start the producer.

## What this demo does not cover

- Direct, Topic, and Headers exchanges
- Dead-letter queues
- Retry with backoff
- MassTransit

The previous branch covered Direct. The next exchange type is Topic, where routing uses patterns such as `*` and `#`.
