# Headers Exchange

This folder is the Headers exchange demo for the `rabbitmq-headers` branch. It uses the official `RabbitMQ.Client` library and four .NET 10 console apps.

Read the repository root `README.md` first for the overall RabbitMQ architecture. This page explains Headers routing and how this demo proves it.

## What a Headers exchange does

A Headers exchange routes messages by **message headers**, not by the routing key.

The producer publishes a message with a headers table. A queue binding also supplies a headers table and an `x-match` argument.

| `x-match` | Meaning |
|---|---|
| `all` | Every header in the binding must be present on the message with the same value. This is the default. |
| `any` | At least one header in the binding must match. |

Rules used by this demo:

- The routing key is ignored. This demo publishes and binds with an empty routing key.
- Header names and values must match exactly.
- `x-match` is a binding argument, not a message header.
- If several queues match, each matching queue receives a copy.
- If no queue matches, the message is unroutable.

Headers is less common than Topic. Use it when routing depends on several metadata fields at once, such as format and document type.

```text
                         HeadersExchange
                    type = headers, durable
                    routing key ignored
                              |
        +---------------------+---------------------+
        |                     |                     |
        v                     v                     v
 x-match=all            x-match=any            x-match=any
 format=pdf             format=xml             type=invoice
 type=report
        |                     |                     |
        v                     v                     v
 PdfReportQueue            XmlQueue            InvoiceQueue
        |                     |                     |
        v                     v                     v
 PdfReportConsumer       XmlConsumer         InvoiceConsumer
```

## Demo topology

| Item | Value |
|---|---|
| Exchange | `HeadersExchange` |
| Exchange type | Headers |
| Exchange durability | Durable |
| Pdf report queue | `PdfReportQueue`, durable, non-exclusive |
| Xml queue | `XmlQueue`, durable, non-exclusive |
| Invoice queue | `InvoiceQueue`, durable, non-exclusive |
| Broker | `localhost:5672` |
| Credentials | `guest` / `guest` |

Queues are durable and non-exclusive because current RabbitMQ rejects transient non-exclusive queues by default.

## Projects

| Project | Role |
|---|---|
| `Headers.Producer` | Declares the Headers exchange and publishes messages with headers |
| `Headers.PdfReportConsumer` | Consumes `PdfReportQueue` |
| `Headers.XmlConsumer` | Consumes `XmlQueue` |
| `Headers.InvoiceQueue` | Consumes `InvoiceQueue` |

Open `Headers.Producer/Headers.Producer.slnx` to load all four projects.

Each app uses one connection and one channel.

## Topology ownership

This demo splits responsibility:

- The **producer** declares only the exchange and publishes.
- Each **consumer** declares the same exchange, declares its own queue, binds that queue with header arguments, and consumes.

The consumers must be running, and their bindings must exist, before the producer publishes.

## How the producer works

`Headers.Producer` connects to RabbitMQ, then:

1. Declares `HeadersExchange` as a durable Headers exchange.
2. Publishes four messages, each with `format` and `type` headers.

Published messages:

| Body | Headers |
|---|---|
| `Pdf Report` | `format=pdf`, `type=report` |
| `Pdf Invoice` | `format=pdf`, `type=invoice` |
| `Xml Report` | `format=xml`, `type=report` |
| `Xml Invoice` | `format=xml`, `type=invoice` |

The producer channel enables publisher confirmations. Each publish is also:

- **persistent** (`Persistent = true`)
- **mandatory**, so RabbitMQ returns the message if it cannot be routed to any queue
- sent with an empty routing key

The headers are attached through `BasicProperties.Headers`. A Headers exchange cannot route a message that has no headers.

## How the consumers work

Each consumer declares the same durable Headers exchange, declares its own durable queue, binds with header arguments, and consumes from the **queue name**.

| Consumer | Queue | Binding arguments |
|---|---|---|
| `Headers.PdfReportConsumer` | `PdfReportQueue` | `x-match=all`, `format=pdf`, `type=report` |
| `Headers.XmlConsumer` | `XmlQueue` | `x-match=any`, `format=xml` |
| `Headers.InvoiceQueue` | `InvoiceQueue` | `x-match=any`, `type=invoice` |

All consumers use manual acknowledgement:

- `autoAck: false`
- `BasicAckAsync` after the message is printed

## Match table

| Message | Pdf report (`all`) | Xml (`any`, `format=xml`) | Invoice (`any`, `type=invoice`) |
|---|---|---|---|
| `Pdf Report` | yes | no | no |
| `Pdf Invoice` | no | no | yes |
| `Xml Report` | no | yes | no |
| `Xml Invoice` | no | yes | yes |

That table is the Headers lesson:

- `all` requires every binding header to match
- `any` accepts a message when at least one binding header matches
- `Xml Invoice` matches two queues, so both of those consumers receive a copy

## Prerequisites

- .NET 10 SDK
- RabbitMQ running locally on port `5672`
- Management UI available at [http://localhost:15672](http://localhost:15672) if you want to inspect exchanges, queues, and bindings

If `HeadersExchange` or the queues were created with different type or durability flags, delete those objects and run the apps again.

## How to run

Start the consumers first, then the producer. Leave the consumer windows open.

From the `Headers` folder:

```powershell
dotnet run --project Headers.PdfReportConsumer/Headers.PdfReportConsumer.csproj
```

```powershell
dotnet run --project Headers.XmlConsumer/Headers.XmlConsumer.csproj
```

```powershell
dotnet run --project Headers.InvoiceQueue/Headers.InvoiceQueue.csproj
```

```powershell
dotnet run --project Headers.Producer/Headers.Producer.csproj
```

Stop a consumer with Enter.

## Expected result

The pdf-report consumer prints:

```text
Received message - Pdf Report
```

The xml consumer prints:

```text
Received message - Xml Report
Received message - Xml Invoice
```

The invoice consumer prints:

```text
Received message - Pdf Invoice
Received message - Xml Invoice
```

`Pdf Report` must not appear in the xml or invoice windows. `Pdf Invoice` must appear only in the invoice window. `Xml Invoice` must appear in both the xml and invoice windows. That split is the Headers routing proof.

## Common error

```text
RabbitMQ.Client.Exceptions.PublishReturnException: 312 NO_ROUTE Exchange: HeadersExchange Routing Key:
```

This means the producer published with `mandatory: true` while no queue matched the message headers. Start all three consumers first, confirm the bindings in the management UI, then start the producer.

## What this demo does not cover

- Direct, Fanout, and Topic exchanges
- Dead-letter queues
- Retry with backoff
- MassTransit

The previous branches covered Direct, Fanout, and Topic. This branch completes the four RabbitMQ exchange types.
