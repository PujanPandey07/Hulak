# Hulak

A small order system built to learn **microservices and distributed systems**. _Hulak_ (हुलाक) means post: the project is about messages travelling between services, and what happens when they don't arrive.

This is a learning project. Payments and emails are simulated, and it is not production-ready.

## Architecture

```mermaid
flowchart TB
    client["Client (Swagger UI)"] -->|HTTP :8080| gateway["API Gateway"]
    gateway -->|HTTP| order["Order Service"]
    order -->|HTTP, waits for answer| payment["Payment Service"]
    order --> orderdb[("Order DB<br/>orders + outbox")]
    payment --> paymentdb[("Payment DB")]
    order -->|publishes| mq[["RabbitMQ<br/>queue: order_created"]]
    mq -->|delivers| notify["Notification Worker"]
    notify -->|publishes notification_sent| mq
    mq -->|delivers the reply| order
```

| Part                 | Job                                                                     | Reachable from your machine        |
| -------------------- | ----------------------------------------------------------------------- | ---------------------------------- |
| API Gateway          | The single front door. Forwards requests, returns 503 or 504 on failure | `localhost:8080`                   |
| Order Service        | Runs the order workflow                                                 | No, internal only                  |
| Payment Service      | Simulated payments, at most one per order                               | No, internal only                  |
| Notification Worker  | Consumes messages and "sends" the email                                 | No, it has no API                  |
| RabbitMQ             | Holds messages until the worker takes them                              | `localhost:15672` (dashboard)      |
| Order DB, Payment DB | One PostgreSQL per service                                              | `localhost:5440`, `localhost:5441` |

## How one order flows

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant O as Order
    participant P as Payment
    participant Q as RabbitMQ
    participant N as Notification

    C->>G: POST /orders + idempotency-key
    G->>O: forward
    O->>O: save order as payment_pending
    O->>P: POST /payments (waits up to 3s)
    P-->>O: paid or declined
    O->>O: in one transaction, update order and write outbox row
    O-->>G: order
    G-->>C: order
    Note over O,Q: every 2s the relay publishes unsent outbox rows
    O->>Q: order_created
    Q->>N: deliver
    N->>Q: notification_sent
    N->>Q: ACK order_created
    Q->>O: deliver notification_sent
    O->>O: mark notification as sent
```

### Order status

| Status                  | Meaning                                                                   |
| ----------------------- | ------------------------------------------------------------------------- |
| `paid`                  | Payment confirmed. The notification goes `pending`, `queued`, then `sent` |
| `declined`              | Payment clearly said no                                                   |
| `payment_pending`       | Result unknown. A background job asks Payment every 10s                   |
| `payment_not_attempted` | Order could not connect to Payment                                        |

`queued` means RabbitMQ has the message. `sent` means the Notification Worker has reported back.

## Running it

You need Docker. Create a `.env` file in the project root (never commit it):

```bash
RABBIT_USER=hulak
RABBIT_PASSWORD=change_me
ORDER_DB_PASSWORD=change_me
PAYMENT_DB_PASSWORD=change_me
```

Use letters, digits and underscores in passwords, because they are placed inside connection URLs.

```bash
docker compose up -d --build
docker compose ps                          # expect 7 running containers
docker compose logs -f order notification
```

Open http://localhost:8080/docs and send `POST /orders` with a new `idempotency-key` header:

```json
{ "item": "momo", "quantity": 2, "amount": 500 }
```

| `amount`   | What the fake Payment Service does                                     |
| ---------- | ---------------------------------------------------------------------- |
| up to 1000 | pays                                                                   |
| over 1000  | declines                                                               |
| 999        | pays, but replies too slowly, so the order starts as `payment_pending` |

`amount` comes from the client only to make testing easy. A real shop calculates the price on the server.

## What we learnt

| Idea                   | The problem                                            | What we did                           |
| ---------------------- | ------------------------------------------------------ | ------------------------------------- |
| Asynchronous messaging | A slow or stopped email service held up orders         | Put RabbitMQ between them             |
| Manual ACK             | A crashed worker could lose a message                  | ACK only after the work               |
| At-least-once delivery | A message can arrive again                             | Accept it, and design for duplicates  |
| API Gateway            | Clients had to know every service                      | One front door                        |
| Timeouts               | "No reply" looked like "failed", but the order existed | Treat it as unknown                   |
| Idempotency keys       | A retry created a second order                         | Same key returns the same order       |
| Database per service   | Services sharing data become tied together             | Each owns its database                |
| Reconciliation         | Order and Payment disagreed after a timeout            | Ask Payment again later               |
| Outbox pattern         | A paid order's message could be lost                   | Save it with the order, publish later |

**HTTP or a message?** Use HTTP when you need the answer to continue (payment). Use a message when the work can happen later (email).

## Failure tests

| Test                                                | Result                                                            |
| --------------------------------------------------- | ----------------------------------------------------------------- |
| Kill the worker before it ACKs                      | Message was delivered again                                       |
| Make Order slower than the gateway's timeout        | Client got 504, but the order existed                             |
| Retry with the same idempotency key                 | Same order returned, no duplicate                                 |
| Accept an order while RabbitMQ is stopped           | Order saved, message published after RabbitMQ returned            |
| Stop `payment`, place an order, start it again      | `payment_pending` at first, then `paid` and notification `queued` |
| Stop `order`, send a request, start it again        | Gateway said Order was unavailable, and no order was created      |
| Stop `payment-db`, place an order, start it again   | `payment_pending` at first, then `paid` and notification `queued` |
| Stop `notification`, place an order, start it again | Order succeeded and stayed `queued`, then turned `sent`           |

To repeat the Docker tests, use `docker compose stop <name>`, then `docker compose start <name>`.

## Known limitations

- The worker is not idempotent, so a redelivered message sends a second email.
- `payment_not_attempted` orders are never retried.
- Reusing an idempotency key with a different body returns the old order instead of an error.
- No authentication, rate limiting, dead letter queue or circuit breaker.
- Tables are created at startup, with no migrations.
- The relay and the payment checker assume a single copy of Order Service.
