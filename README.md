# RabbitMQ Concept & Architecture — The Big Picture

This document is the architecture baseline for the `main` branch of this learning repository. It follows the course outline:

1. [Introduction](#1-introduction)
2. [What Is RabbitMQ?](#2-what-is-rabbitmq)
3. [RabbitMQ Architecture](#3-rabbitmq-architecture)
4. [AMQP Protocol](#4-amqp-protocol)
5. [Exchange Types](#5-exchange-types)
6. [Message Delivery & Reliability](#6-message-delivery--reliability)

The later branches of this repository implement the four RabbitMQ exchange types one at a time. Read this page first so the routing, acknowledgement, and retry behavior in those branches has a shared vocabulary.

---

## 1. Introduction

Modern applications are often split into independent services: an Order Service, an Inventory Service, a Payment Service, a Notification Service. Those services still need to talk to each other.

A direct HTTP call is simple, but it couples the caller to the callee:

- The caller must know the callee’s address.
- The caller waits while the callee works.
- If the callee is down, the caller’s request fails immediately.
- A sudden spike of requests can overwhelm the callee.

Message-based communication solves this by placing a broker between services. The producer publishes a message and continues. The broker stores and routes that message. The consumer processes it when it is ready.

RabbitMQ is the broker used in this repository. The rest of this document explains how RabbitMQ is structured, how a message travels through it, and how delivery can be made reliable.

---

## 2. What Is RabbitMQ?

RabbitMQ is an open-source **message broker** used for building message-based systems.

A message broker is a server that:

- Accepts messages from producers
- Stores those messages
- Routes them to the correct destination
- Delivers them to consumers
- Tracks whether a consumer has finished processing a message

RabbitMQ is written in Erlang and implements the **AMQP** messaging model (Advanced Message Queuing Protocol). Applications do not talk to each other directly. They talk to RabbitMQ.

### What RabbitMQ is used for

| Use case | Example |
|---|---|
| Decouple services | Order Service publishes `OrderCreated`. Inventory, Payment, and Email services consume it independently. |
| Absorb traffic spikes | Producers can publish faster than consumers can process. Messages wait in queues. |
| Background work | A web API accepts a request, publishes a job, and returns quickly. A worker processes the job later. |
| Broadcast events | One event is copied to every interested service. |
| Work distribution | Several identical workers consume from the same queue and share the load. |
| Reliable hand-off | A message stays in the queue until a consumer acknowledges successful processing. |

### What RabbitMQ is not

RabbitMQ is a broker, not a database and not an application framework. It does not contain your business rules. Your producer and consumer applications decide what a message means and what to do with it. RabbitMQ decides how the message is stored, routed, and delivered.

### Core idea in one sentence

A **producer** publishes a message to an **exchange**. The exchange uses **bindings** and a **routing key** (or headers) to place the message into one or more **queues**. A **consumer** reads the message from a queue and later **acknowledges** it.

---

## 3. RabbitMQ Architecture

### 3.1 The big picture

```text
 ┌──────────────┐         ┌─────────────────────────────────────────┐         ┌──────────────┐
 │   Producer   │         │                 RabbitMQ                │         │   Consumer   │
 │ Order Service│         │                                         │         │Inventory Svc │
 │              │ publish │  ┌──────────┐   bind    ┌────────────┐  │ deliver │              │
 │ OrderCreated ├────────►│  │ Exchange │──────────►│   Queue    │──┼────────►│ handle event │
 │              │         │  └──────────┘           └────────────┘  │         │              │
 └──────────────┘         │         ▲                               │         └──────────────┘
                          │         │ routing rules                 │
                          │         │ + routing key / headers       │
                          └─────────────────────────────────────────┘
```

The producer never writes directly into a queue in the usual application flow. It publishes to an exchange. The exchange is the router. The queue is the buffer. The consumer is the worker.

### 3.2 RabbitMQ architecture components

#### 1. Producer / Publisher

The application that sends a message to RabbitMQ.

Example: Order Service publishes an `OrderCreated` message after a customer places an order.

Responsibilities of a producer:

- Open a connection to RabbitMQ
- Create a channel
- Declare the exchange it will publish to, if the application owns that topology
- Build the message body, properties, and headers
- Publish the message to a named exchange with a routing key
- Optionally wait for broker confirmation that the message was accepted

A producer does **not** need to know which consumers exist. It only needs to know the exchange name, the routing key (or headers), and the message contract.

#### 2. Exchange

The exchange receives messages from producers and decides which queue or queues should receive them, based on its type and routing rules.

Important exchange facts:

- An exchange does not store messages. It routes them.
- If no queue is bound in a way that matches the message, the message is unroutable and is dropped by default, unless the producer requested mandatory return or an alternate exchange is configured.
- RabbitMQ creates several default exchanges automatically, including the default direct exchange named `""` (empty string). Publishing to the default exchange with a routing key equal to a queue name delivers the message to that queue.
- Application exchanges are usually declared explicitly with a name, a type, and durability settings.

Exchange declaration settings you will see often:

| Setting | Meaning |
|---|---|
| `durable` | The exchange definition survives a broker restart. |
| `autoDelete` | The exchange is deleted when the last binding is removed. |
| `internal` | The exchange cannot be published to directly by clients. It is used for exchange-to-exchange routing. |
| `arguments` | Optional extra behavior, such as an alternate exchange. |

#### 3. Queue

A queue holds messages until consumers receive and process them. Messages can remain queued while consumers are busy or unavailable, subject to queue and message configuration.

A queue is where buffering actually happens. If three producers publish faster than one consumer can process, the queue grows. When the consumer catches up, the queue shrinks.

Queue declaration settings you will see often:

| Setting | Meaning |
|---|---|
| `durable` | The queue definition survives a broker restart. |
| `exclusive` | The queue can be used by only one connection and is deleted when that connection closes. |
| `autoDelete` | The queue is deleted when the last consumer unsubscribes. |
| `arguments` | Optional extra behavior: TTL, max length, dead-letter exchange, queue type, and more. |

Durability of the **queue** and persistence of the **message** are separate:

- A durable queue keeps the queue definition after a restart.
- A persistent message (`delivery_mode: 2`) is written to disk so it can survive a restart.
- For a message to survive a broker restart, the queue should be durable **and** the message should be persistent.

Queue types commonly used today:

- **Classic queues**: the original queue type, suitable for many workloads.
- **Quorum queues**: replicated queues designed for data safety in a cluster.

For this learning repository, classic durable queues are enough to understand routing and acknowledgements.

#### 4. Binding and Routing Key

A **binding** connects an exchange to a queue, optionally with a routing pattern. The **routing key** helps the exchange determine where a message goes.

Think of a binding as a subscription rule:

```text
Queue "inventory-queue" is bound to exchange "orders-exchange"
with binding key "order.created"
```

When a producer publishes:

```text
Exchange:    orders-exchange
Routing key: order.created
```

the exchange compares that routing key with its bindings and, if the rule matches, copies the message into `inventory-queue`.

Key terms:

| Term | Who sets it | Purpose |
|---|---|---|
| Routing key | Producer, at publish time | Label attached to the message |
| Binding key | Application, when binding a queue | Pattern or exact key the queue is interested in |
| Binding | Broker topology | The link from exchange to queue |

The exact matching rule depends on the exchange type. Direct requires equality. Topic allows wildcards. Fanout ignores keys. Headers ignores the routing key and inspects message headers.

A queue can have many bindings. An exchange can route to many queues. One published message can therefore land in zero, one, or many queues.

#### 5. Consumer

The application that receives and processes messages from a queue.

Example: Inventory Service handles an `OrderCreated` message by reserving stock.

Responsibilities of a consumer:

- Open a connection and channel
- Declare or check the queue it will consume
- Subscribe to the queue
- Process each delivered message
- Acknowledge success, or reject / negatively acknowledge failure

RabbitMQ **pushes** messages to subscribed consumers. The consumer does not poll in a loop in the usual AMQP consume model. After subscribe, the broker delivers messages as they become available, subject to prefetch.

### 3.3 Supporting architecture pieces

The five components above are the core model. A complete RabbitMQ setup also uses the following.

#### Virtual host

A virtual host (`vhost`) is an isolated namespace inside one RabbitMQ broker. Exchanges, queues, bindings, and permissions belong to a vhost. The default vhost is `/`.

Use separate vhosts when you want isolation between environments or applications on the same broker, for example `/dev` and `/prod`.

#### Connection

A connection is a TCP link from an application to RabbitMQ. Opening a connection is relatively expensive. Applications usually keep one long-lived connection per process and reuse it.

A connection authenticates with a username and password and selects a vhost.

#### Channel

A channel is a lightweight virtual session inside a connection. Most AMQP operations happen on a channel: declare, bind, publish, consume, ack.

Typical practice:

- One connection per application process
- One or more channels, often one channel per publishing or consuming thread
- Do not share a channel across threads unless the client library documents that it is safe

#### User and permissions

RabbitMQ users have permissions per vhost:

- **configure**: declare and delete exchanges and queues
- **write**: publish and bind
- **read**: consume and inspect

The default local user is `guest` / `guest`, and it is allowed only from localhost.

#### Management plugin

The management plugin exposes a web UI, commonly at `http://localhost:15672`. Use it to inspect exchanges, queues, bindings, message rates, unacked messages, and consumer counts. It is the fastest way to verify that a branch in this repository created the topology you intended.

### 3.4 End-to-end message flow

Using the Order Service example from this course:

1. Inventory Service starts, connects to RabbitMQ, declares `inventory-queue`, binds it to `orders-exchange` with key `order.created`, and begins consuming.
2. A customer places an order.
3. Order Service publishes an `OrderCreated` message to `orders-exchange` with routing key `order.created`.
4. The exchange finds the matching binding and enqueues a copy of the message in `inventory-queue`.
5. RabbitMQ delivers the message to Inventory Service.
6. Inventory Service reserves stock.
7. Inventory Service sends **ACK**. RabbitMQ removes the message from the queue.

If Inventory Service is down at step 4, the message waits in `inventory-queue`. When the service comes back and subscribes, RabbitMQ delivers the waiting message.

### 3.5 Topology ownership

In a real system, decide who declares exchanges, queues, and bindings.

A practical convention:

- The **consumer** owns its queue and bindings, because the queue exists for that consumer’s work.
- The **producer** owns the exchange it publishes to, or both sides declare the same exchange idempotently.
- Declarations should be idempotent: declaring an exchange or queue that already exists with the same settings succeeds.

If a producer publishes before any matching binding exists, the message is unroutable. For learning demos, start consumers first, then publish.

---

## 4. AMQP Protocol

### 4.1 What AMQP is

**AMQP** stands for **Advanced Message Queuing Protocol**.

AMQP is a messaging protocol that defines how applications communicate with a message broker, including how they publish messages, consume messages, and manage delivery.

AMQP standardizes the conversation:

- How a client opens a connection and authenticates
- How a client creates a channel
- How exchanges, queues, and bindings are declared
- How a message is published
- How a message is delivered to a consumer
- How a consumer acknowledges, rejects, or recovers a message

Because the protocol is standard, a .NET producer and a Python consumer can share the same RabbitMQ broker as long as they agree on exchange names, routing keys, and the message body format.

RabbitMQ’s primary protocol is **AMQP 0-9-1**. RabbitMQ can also speak other protocols through plugins, such as MQTT and STOMP. This repository uses AMQP 0-9-1 through the official RabbitMQ .NET client.

### 4.2 AMQP building blocks

| AMQP concept | Role |
|---|---|
| Connection | Authenticated TCP session with the broker |
| Channel | Multiplexed session used for commands |
| Exchange | Routing target named by the producer |
| Queue | Storage named by the consumer |
| Binding | Rule that links an exchange to a queue |
| Message | Body + properties + routing metadata |
| Basic.Publish | Command that sends a message |
| Basic.Consume / Basic.Get | Commands that receive messages |
| Basic.Ack / Basic.Nack / Basic.Reject | Commands that settle a delivery |

### 4.3 RabbitMQ message

A RabbitMQ message has three layers: the body, the properties and headers, and the publishing metadata.

#### ① Message body (payload)

The body is the application data. RabbitMQ treats it as an opaque byte array. The broker does not need to understand JSON, XML, or protobuf. Producers and consumers must agree on the format.

Example `OrderCreated` payload:

```json
{
  "eventType": "OrderCreated",
  "orderId": 101,
  "customerId": 50,
  "totalAmount": 2499.00,
  "currency": "INR",
  "items": [
    {
      "productId": 501,
      "quantity": 2
    }
  ]
}
```

Keep payloads versionable. Include an event type and enough identifiers for the consumer to do its work. Avoid putting secrets in message bodies.

#### ② Message properties and headers

Properties are AMQP metadata fields. Headers are an application-defined dictionary inside the properties.

Example properties:

```text
content_type:    application/json
message_id:      evt-1001
correlation_id:  req-789
delivery_mode:   2
```

Common properties:

| Property | Purpose |
|---|---|
| `content_type` | Format of the body, for example `application/json`. |
| `content_encoding` | Encoding of the body, for example `utf-8`. |
| `message_id` | Unique id of this message or event. Useful for idempotency. |
| `correlation_id` | Id that ties a reply or a workflow to an earlier request. |
| `delivery_mode` | `1` = transient, `2` = persistent. Persistent messages are written to disk. |
| `timestamp` | Time the producer created the message. |
| `type` | Application message type, for example `OrderCreated`. |
| `app_id` | Name of the producing application. |
| `reply_to` | Queue name a consumer should use when sending a reply. |
| `expiration` | Per-message TTL in milliseconds, as a string. |
| `headers` | Custom key/value map. Headers exchanges route on this map. |
| `priority` | Optional priority if the queue supports it. |

`delivery_mode: 2` is the usual choice for business events that must survive a broker restart.

Headers are especially important for the headers exchange, and they are also useful on any exchange for tracing, tenant id, or schema version.

#### ③ Publishing metadata

Publishing metadata is not stored as the business payload. It tells RabbitMQ where to route the message.

```text
Exchange:     orders-exchange
Routing key:  order.created
```

- The **exchange** selects the router.
- The **routing key** is the label the exchange uses for direct and topic routing.
- For a fanout exchange, the routing key is ignored.
- For a headers exchange, routing uses headers instead of the routing key.

A complete publish therefore looks like this:

```text
Publish
  exchange     = orders-exchange
  routing key  = order.created
  properties   = content_type, message_id, correlation_id, delivery_mode, headers
  body         = OrderCreated JSON
```

### 4.4 Connection and channel lifecycle

A typical AMQP client session:

1. Connect to `amqp://localhost:5672` with credentials and vhost.
2. Create a channel.
3. Declare exchange, queue, and binding as needed.
4. Publish or consume.
5. Close the channel, then close the connection.

If the connection drops, in-flight unacked messages can be requeued. Clients should reconnect and resubscribe. Production services usually use automatic recovery in the client library.

### 4.5 Prefetch and fair dispatch

`Basic.Qos` with a prefetch count tells RabbitMQ how many unacked messages a consumer may hold at once.

- Prefetch `1` means the broker gives the consumer a new message only after the previous one is acked. This is fairer when some messages take longer than others.
- A higher prefetch can improve throughput when processing is fast and uniform.

Prefetch applies per consumer or per channel, depending on the client call. For learning, start with prefetch `1` and manual acknowledgements so each delivery is easy to observe.

---

## 5. Exchange Types

RabbitMQ has four exchange types. Each type is a different routing algorithm. The producer always publishes to an exchange. The exchange type decides how that publish is matched to queues.

```text
                 ┌────────────────────┐
 Publish ───────►│      Exchange      │
                 │  type = ?          │
                 └─────────┬──────────┘
           ┌───────────────┼────────────────┬─────────────────┐
           ▼               ▼                ▼                 ▼
        Direct          Fanout            Topic            Headers
     exact key       all bound        key pattern       header match
                       queues
```

This repository will implement each type on its own branch.

### 5.1 Direct Exchange

A **direct** exchange routes messages to queues whose binding key **exactly matches** the message’s routing key.

```text
Producer
  routing key = "payments"
        │
        ▼
┌───────────────────┐
│  direct exchange  │
│  "billing"        │
└─────────┬─────────┘
          │ exact match
   ┌──────┴───────┐
   │              │
   ▼              ▼
payments        email
binding=        binding=
"payments"      "email"
```

Rules:

- Match is exact and case-sensitive: `payments` matches `payments`, and does not match `Payments` or `payment`.
- One routing key can match several queues if those queues share the same binding key. Each matching queue receives a copy.
- One queue can bind with several keys. A message matching any of those keys is delivered to that queue.

When to use direct:

- Work that belongs to one named destination
- Commands such as `payments`, `inventory`, `email`
- Simple point-to-point routing through a named exchange

Learning demo for the direct branch:

- Bind `payments-queue` with key `payments`
- Bind `email-queue` with key `email`
- Publish with routing key `payments` and confirm that only the payments consumer receives it

### 5.2 Fanout Exchange

A **fanout** exchange routes a copy of a message to **every queue bound to the exchange**, ignoring routing keys.

```text
Producer
  routing key ignored
        │
        ▼
┌───────────────────┐
│  fanout exchange  │
│  "order-events"   │
└─────────┬─────────┘
          │ copy to every binding
   ┌──────┼──────────┐
   ▼      ▼          ▼
inventory payment   email
 queue     queue    queue
```

Rules:

- Routing keys and binding keys are ignored.
- Every currently bound queue receives its own copy.
- If no queue is bound, the message is unroutable.

When to use fanout:

- Broadcast a fact to every interested service
- Cache invalidation
- “Something happened” notifications where every subscriber needs the same event

Learning demo for the fanout branch:

- Bind two or more queues to one fanout exchange
- Publish once
- Confirm that every consumer prints the same event

### 5.3 Topic Exchange

A **topic** exchange routes messages using routing-key **patterns**.

Routing keys are usually dotted words, for example `order.created`, `order.paid`, `inventory.reserved`.

Wildcards in the **binding key**:

| Wildcard | Meaning | Example |
|---|---|---|
| `*` | Exactly one word | `order.*` matches `order.created` and `order.paid` |
| `#` | Zero or more words | `order.#` matches `order`, `order.created`, and `order.eu.created` |

```text
Bindings
  audit-queue     <-  order.#
  created-queue   <-  order.created
  payment-queue   <-  *.paid

Publish routing key = order.paid
  matches audit-queue     because order.#
  matches payment-queue   because *.paid
  misses  created-queue   because order.created is exact in this binding
```

Rules:

- Words are separated by `.`.
- `*` matches one word only: `order.*` matches `order.created`, and does not match `order.eu.created`.
- `#` can match zero words: `order.#` matches `order`.
- A binding key of `#` matches every routing key, which makes the topic exchange behave like fanout.

When to use topic:

- Event streams with a naming convention
- Selective subscription, such as “all order events” versus “only payment events”
- Most microservice event buses

Learning demo for the topic branch:

- Bind one consumer to `order.*`
- Bind another consumer to `order.#`
- Publish `order.created`, `order.paid`, and `order.eu.created`
- Record which consumer receives which message

### 5.4 Headers Exchange

A **headers** exchange routes messages based on **message headers** rather than routing keys.

The producer publishes with a headers table. The queue binding also supplies a headers table and an `x-match` argument.

| `x-match` | Meaning |
|---|---|
| `all` | Every header in the binding must be present on the message with the same value. This is the default. |
| `any` | At least one header in the binding must match. |

```text
Message headers
  format = pdf
  type   = report

Binding A: x-match=all, format=pdf, type=report   -> match
Binding B: x-match=any, format=pdf, type=invoice  -> match, because format=pdf
Binding C: x-match=all, format=pdf, type=invoice  -> miss, because type differs
```

Rules:

- The routing key is ignored.
- Header names and values must match exactly.
- `x-match` is a binding argument, not a message header.

When to use headers:

- Routing depends on several attributes at once
- The routing decision is metadata, such as format, region, or tenant, rather than a single key string

Headers exchanges are less common than topic exchanges. Topic routing is usually easier to inspect and operate. Use headers when a single routing key cannot express the rule cleanly.

Learning demo for the headers branch:

- Bind one queue with `x-match=all`
- Bind another queue with `x-match=any`
- Publish messages that match both, one, or neither binding

### 5.5 Choosing an exchange type

| Need | Exchange type |
|---|---|
| Send to queues that subscribed to one exact key | Direct |
| Send a copy to every subscriber | Fanout |
| Send by category or pattern, such as `order.*` | Topic |
| Send by a combination of metadata fields | Headers |

Default exchange note: RabbitMQ’s unnamed default exchange is a direct exchange. Publishing with an empty exchange name and a routing key equal to the queue name is a shortcut for “put this message on that queue.” Named exchanges are the right model for this learning project, because they make routing visible.

### 5.6 Exchange-to-exchange bindings

AMQP allows an exchange to be bound to another exchange. A common pattern is a fanout or topic exchange that forwards into more specific exchanges. This repository can stay with exchange-to-queue bindings until the four exchange types are clear.

---

## 6. Message Delivery & Reliability

Routing a message into a queue is only half of reliability. The other half is what happens while a consumer is processing, what happens if the consumer fails, and what happens if the message can never be processed.

### 6.1 Message Acknowledgements (ACK / NACK)

RabbitMQ needs to know when a delivery is finished.

#### ACK

**ACK** means the consumer confirms successful processing. RabbitMQ can then remove the message from the queue.

Use manual acknowledgements in real consumers:

- `autoAck: true` tells RabbitMQ to consider the message done as soon as it is delivered. If the consumer crashes after delivery and before finishing the work, the message is already gone.
- `autoAck: false` keeps the message unacked until the consumer explicitly acks. If the consumer dies first, RabbitMQ can redeliver the message.

Ack only after the business work succeeds: database write committed, email accepted by the downstream system, or whatever “done” means for that consumer.

#### NACK / Reject

**NACK** or **Reject** means the consumer indicates it could not process the message.

Depending on the configuration, a rejected message can be:

- **Requeued**, so it can be delivered again
- **Discarded**, if requeue is false and no dead-lettering is configured
- **Routed to a dead-letter exchange**, if the queue has dead-letter settings and the message is rejected or expires without requeue

`Basic.Reject` settles one message. `Basic.Nack` can settle one message or all unacked messages up to a delivery tag, depending on the `multiple` flag.

Practical rule:

- Transient failure, such as a database timeout: nack or reject with requeue, preferably after a delay, or dead-letter into a retry path
- Permanent failure, such as invalid JSON or a missing required field: reject without requeue, and dead-letter the message for inspection

### 6.2 Competing Consumers and Redelivery

#### Competing consumers

Several consumers can subscribe to the **same queue**. RabbitMQ distributes deliveries among the available consumers. This is the competing-consumers pattern.

```text
                 ┌──────────────┐
 messages ──────►│  work-queue  │
                 └──────┬───────┘
            ┌───────────┼───────────┐
            ▼           ▼           ▼
        worker A    worker B    worker C
```

Each message is delivered to one consumer of that queue, not to all of them. Use competing consumers to scale out work. Use separate queues, or a fanout/topic exchange, when every service needs its own copy of the event.

#### Redelivery

If a consumer dies before acknowledging a message, RabbitMQ can requeue and redeliver it. The redelivered message has a `redelivered` flag.

This can lead to **duplicate processing**:

1. Consumer receives a message.
2. Consumer updates the database.
3. Consumer crashes before ACK.
4. RabbitMQ redelivers the message.
5. Another consumer, or the restarted consumer, performs the same update again.

Consumers should be designed to handle duplicates safely. This is called **idempotency**.

Idempotency techniques:

- Store processed `message_id` values and skip a message that was already applied
- Use natural business keys, such as `orderId`, and make the write an upsert
- Make the consumer’s side effect safe to repeat, for example “set status to Paid” rather than “increment payment count”

At-least-once delivery is the normal RabbitMQ guarantee with manual acks: a message is processed one or more times. Exactly-once processing is an application design problem, not a broker switch.

### 6.3 Retry and Dead-Letter Queues (DLQ)

#### Retry

Retry **transient** failures, such as a temporary database outage.

Good retry behavior:

- Retry a limited number of times
- Wait between attempts, preferably with backoff
- Keep the original message id so later attempts remain idempotent

Avoid retrying forever. Avoid immediately retrying in a tight loop. A tight loop can pin a consumer on one poison message and stall the queue.

A simple learning approach:

- On transient failure, nack with requeue and let another attempt happen
- Count attempts in a header
- After the limit, reject without requeue so the message can be dead-lettered

A more production-ready approach uses a retry queue with TTL. The failed message is published to a wait queue. When the TTL expires, the message dead-letters back to the original exchange or queue.

#### Dead-letter exchange and dead-letter queue

A message is dead-lettered when:

- It is rejected or nacked with `requeue = false`
- It expires because of a TTL
- The queue exceeds its max length and drops the message according to its overflow policy

If the original queue is configured with `x-dead-letter-exchange`, RabbitMQ republishes the dead-lettered message to that exchange. A **dead-letter queue (DLQ)** is a normal queue bound to that exchange, used for inspection and recovery.

```text
Consumer fails permanently
        │
        ▼
 original queue  --reject, requeue=false-->  dead-letter exchange
                                                    │
                                                    ▼
                                            dead-letter queue
                                                    │
                                                    ▼
                                         operator or recovery worker
```

Dead-letter headers added by RabbitMQ include the original exchange, routing key, queue, and the reason: `rejected`, `expired`, or `maxlen`.

Use a DLQ so poison messages leave the main queue. Inspect them, fix the bug or the data, and republish if the work still needs to happen.

### 6.4 Publisher confirms

Consumer acks protect the path from broker to consumer. **Publisher confirms** protect the path from producer to broker.

With confirms enabled, RabbitMQ tells the producer that it has accepted responsibility for the message. If the producer never receives a confirm, it can retry the publish. Confirm retries can also create duplicates, so consumers still need idempotency.

For this learning repository, start with consumer manual acks. Add publisher confirms once the consume path is clear.

### 6.5 Reliability checklist

Use this checklist when reviewing any branch in this repository:

- Queues that must survive restart are durable
- Business messages that must survive restart use `delivery_mode: 2`
- Consumers use manual acknowledgements
- ACK happens after successful processing
- Failed messages are requeued, retried with a limit, or dead-lettered
- Consumers can process the same `message_id` twice without corrupting data
- Prefetch is set deliberately
- Unroutable publishes are noticed during testing: start consumers and bindings before publishing, or handle returned messages

---

## 7. How This Repository Uses the Architecture

`main` holds this architecture baseline. Each later branch focuses on one exchange type and should keep the same producer/consumer shape so the routing difference is easy to see.

| Branch | Exchange type | What the demo should prove |
|---|---|---|
| Direct exchange branch | Direct | A routing key reaches only queues with the exact same binding key |
| Fanout exchange branch | Fanout | One publish is copied to every bound queue |
| Topic exchange branch | Topic | `*` and `#` bindings receive different subsets of messages |
| Headers exchange branch | Headers | `x-match=all` and `x-match=any` produce different matches |

Recommended local topology for every branch:

- RabbitMQ broker on `localhost:5672`
- Management UI on `http://localhost:15672`
- One producer application
- One or more consumer applications
- Console output that prints exchange, routing key or headers, queue name, and payload

---

## 8. Glossary

| Term | Meaning |
|---|---|
| Broker | The RabbitMQ server that stores and routes messages |
| Producer / Publisher | Application that sends a message |
| Consumer | Application that receives and processes a message |
| Exchange | Router that receives publishes |
| Queue | Buffer that stores messages for consumers |
| Binding | Rule that connects an exchange to a queue |
| Routing key | Label on a published message |
| Binding key | Key or pattern used when creating a binding |
| ACK | Consumer confirmation of successful processing |
| NACK / Reject | Consumer signal that processing failed |
| Prefetch | Limit on unacked messages per consumer |
| Competing consumers | Multiple consumers sharing one queue |
| Redelivery | Broker delivering an unacked message again |
| Idempotency | Ability to process a duplicate safely |
| DLX | Dead-letter exchange |
| DLQ | Dead-letter queue |
| Vhost | Isolated namespace inside a broker |
| Channel | Lightweight session inside a connection |
| AMQP | Protocol used by clients to talk to RabbitMQ |

---

## 9. Summary

RabbitMQ sits between services as a message broker. Producers publish to exchanges. Exchanges route by type: direct, fanout, topic, or headers. Queues hold messages until consumers process them. AMQP defines the client conversation, including the message body, properties, and publishing metadata. Reliable delivery depends on manual acknowledgements, safe handling of redelivery, bounded retries, and dead-letter queues for messages that cannot be processed.

The next step in this repository is to implement those four exchange types on separate branches, using this architecture as the review baseline.
