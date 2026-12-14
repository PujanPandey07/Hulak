import asyncio
import json
import os
from contextlib import asynccontextmanager

import aio_pika
import asyncpg
import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

load_dotenv()

DB_URL = os.environ["ORDER_DB_URL"]
RABBIT_URL = os.environ["RABBIT_URL"]
PAYMENT_URL = os.getenv("PAYMENT_URL", "http://127.0.0.1:8001")
QUEUE = "order_created"           # Order -> Notification
REPLY_QUEUE = "notification_sent"  # Notification -> Order

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id              SERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    item            TEXT NOT NULL,
    quantity        INT NOT NULL,
    amount          INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'payment_pending',
    notification    TEXT
);
-- messages waiting to be published
CREATE TABLE IF NOT EXISTS outbox (
    id       SERIAL PRIMARY KEY,
    order_id INT NOT NULL REFERENCES orders(id),
    payload  TEXT NOT NULL,
    sent     BOOLEAN NOT NULL DEFAULT FALSE
);
"""


def to_dict(row) -> dict:
    order = dict(row)
    order.pop("idempotency_key")  # internal detail
    return order


async def find_order(order_id: int) -> dict:
    row = await app.state.db.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
    if row is None:
        raise HTTPException(404, "Order not found")
    return to_dict(row)


async def settle(order_id: int, status: str) -> dict:
    """Save the payment result and, if paid, the message to send, together."""
    notification = "pending" if status == "paid" else None

    async with app.state.db.acquire() as conn:
        async with conn.transaction():  # both writes happen, or neither
            row = await conn.fetchrow(
                "UPDATE orders SET status = $2, notification = $3 "
                "WHERE id = $1 AND status = 'payment_pending' RETURNING *",
                order_id, status, notification,
            )
            if row is not None and status == "paid":
                await conn.execute(
                    "INSERT INTO outbox (order_id, payload) VALUES ($1, $2)",
                    order_id, json.dumps(to_dict(row)),
                )
    return await find_order(order_id)


async def on_notification_sent(message: aio_pika.abc.AbstractIncomingMessage):
    """Notification reports that an email went out."""
    try:
        data = json.loads(message.body)
        # safe to run twice: setting 'sent' again changes nothing
        await app.state.db.execute(
            "UPDATE orders SET notification = 'sent' WHERE id = $1",
            data["order_id"],
        )
        await message.ack()  # only after it is saved
        print(f"Order {data['order_id']} notification sent")
    except Exception as exc:
        print(f"Could not record notification: {exc!r}")
        await asyncio.sleep(2)             # avoid a tight retry loop
        await message.nack(requeue=True)   # give it back to try again


async def relay_outbox():
    """Background job: connect to RabbitMQ, listen for replies, publish the outbox."""
    connection = None
    channel = None
    try:
        while True:
            await asyncio.sleep(2)
            try:
                if channel is None:  # not connected yet: try now
                    connection = await aio_pika.connect_robust(RABBIT_URL)
                    new_channel = await connection.channel()
                    await new_channel.declare_queue(QUEUE, durable=True)
                    replies = await new_channel.declare_queue(REPLY_QUEUE, durable=True)
                    # runs per reply
                    await replies.consume(on_notification_sent)
                    channel = new_channel
                    print("Relay connected to RabbitMQ")

                rows = await app.state.db.fetch(
                    "SELECT * FROM outbox WHERE NOT sent ORDER BY id"
                )
                for row in rows:
                    await channel.default_exchange.publish(
                        aio_pika.Message(
                            body=row["payload"].encode(),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        ),
                        routing_key=QUEUE,
                        timeout=5,
                    )
                    await app.state.db.execute(
                        "UPDATE outbox SET sent = TRUE WHERE id = $1", row["id"]
                    )
                    # only move pending -> queued: the reply may already say 'sent'
                    await app.state.db.execute(
                        "UPDATE orders SET notification = 'queued' "
                        "WHERE id = $1 AND notification = 'pending'",
                        row["order_id"],
                    )
                    print(f"Published order {row['order_id']}")
            except Exception as exc:  # rows stay unsent, retried next round
                print(f"Relay will retry: {exc!r}")
    finally:  # runs on shutdown
        if connection is not None:
            await connection.close()


async def check_pending_payments():
    """Background job: resolve orders with an unknown payment."""
    while True:
        await asyncio.sleep(10)
        try:
            rows = await app.state.db.fetch(
                "SELECT id, amount FROM orders WHERE status = 'payment_pending'"
            )
        except Exception as exc:
            print(f"Could not read pending orders: {exc!r}")
            continue

        for row in rows:
            try:
                reply = await app.state.payment.get(f"/payments/{row['id']}")
                if reply.status_code == 404:  # no record: safe to send again
                    reply = await app.state.payment.post(
                        "/payments",
                        json={"order_id": row["id"], "amount": row["amount"]},
                    )
                reply.raise_for_status()
                await settle(row["id"], reply.json()["status"])
                print(f"Order {row['id']} resolved")
            except Exception as exc:
                print(f"Order {row['id']} still pending: {exc!r}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await asyncpg.create_pool(DB_URL)  # only the DB is required
    await app.state.db.execute(SCHEMA)
    async with httpx.AsyncClient(base_url=PAYMENT_URL, timeout=3) as client:
        app.state.payment = client
        jobs = [
            asyncio.create_task(check_pending_payments()),
            asyncio.create_task(relay_outbox()),
        ]
        yield
        for job in jobs:
            job.cancel()
        # let them clean up
        await asyncio.gather(*jobs, return_exceptions=True)
    await app.state.db.close()


app = FastAPI(title="Order Service", lifespan=lifespan)


class OrderIn(BaseModel):
    item: str
    quantity: int = Field(gt=0)
    amount: int = Field(gt=0)  # testing only


@app.post("/orders", status_code=201)
async def create_order(data: OrderIn, idempotency_key: str = Header()):
    row = await app.state.db.fetchrow(
        "INSERT INTO orders (idempotency_key, item, quantity, amount) "
        "VALUES ($1, $2, $3, $4) "
        "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
        idempotency_key, data.item, data.quantity, data.amount,
    )
    if row is None:  # a retry
        existing = await app.state.db.fetchrow(
            "SELECT * FROM orders WHERE idempotency_key = $1", idempotency_key
        )
        return to_dict(existing)

    order_id = row["id"]
    try:
        reply = await app.state.payment.post(
            "/payments", json={"order_id": order_id, "amount": data.amount}
        )
        reply.raise_for_status()
    except httpx.ConnectError:  # never reached Payment
        return await settle(order_id, "payment_not_attempted")
    except httpx.HTTPError:     # unknown result: stays pending
        return await find_order(order_id)
    return await settle(order_id, reply.json()["status"])


@app.get("/orders")
async def list_orders():
    rows = await app.state.db.fetch("SELECT * FROM orders ORDER BY id")
    return [to_dict(row) for row in rows]


@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    return await find_order(order_id)
