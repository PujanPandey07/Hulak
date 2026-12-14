import asyncio
import json
from contextlib import asynccontextmanager

import aio_pika
import asyncpg
import httpx
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

DB_URL = "postgresql://order_user:order_dev@localhost:5440/orders"
RABBIT_URL = "amqp://hulak:hulak_dev@localhost:5672/"
PAYMENT_URL = "http://127.0.0.1:8001"
QUEUE = "order_created"

# created at startup if missing (real projects use migrations, e.g. Alembic)
SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id              SERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    item            TEXT NOT NULL,
    quantity        INT NOT NULL,
    amount          INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'payment_pending',
    notification    TEXT
)
"""


def to_dict(row) -> dict:
    order = dict(row)
    order.pop("idempotency_key")  # internal detail, don't send it back
    return order


async def find_order(order_id: int) -> dict:
    row = await app.state.db.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
    if row is None:
        raise HTTPException(404, "Order not found")
    return to_dict(row)


async def settle(order_id: int, status: str) -> dict:
    """Record the payment result once, and confirm the order if it was paid."""
    # only a pending order can change, so the request and the checker can't both win
    row = await app.state.db.fetchrow(
        "UPDATE orders SET status = $2 "
        "WHERE id = $1 AND status = 'payment_pending' RETURNING *",
        order_id, status,
    )
    if row is None:  # already settled by someone else
        return await find_order(order_id)

    if status == "paid":
        await app.state.channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps(to_dict(row)).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=QUEUE,
        )
        row = await app.state.db.fetchrow(
            "UPDATE orders SET notification = 'queued' WHERE id = $1 RETURNING *",
            order_id,
        )
    return to_dict(row)


async def check_pending_payments():
    """Background job: every 10s, ask Payment about unresolved orders."""
    while True:
        await asyncio.sleep(10)
        try:
            rows = await app.state.db.fetch(
                "SELECT id FROM orders WHERE status = 'payment_pending'"
            )
            for row in rows:
                reply = await app.state.payment.get(f"/payments/{row['id']}")
                if reply.status_code == 200:
                    await settle(row["id"], reply.json()["status"])
                    print(f"Order {row['id']} resolved")
        except Exception as exc:  # one failure must not kill the job
            print(f"Pending check failed: {exc}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await asyncpg.create_pool(DB_URL)  # reusable DB connections
    await app.state.db.execute(SCHEMA)
    connection = await aio_pika.connect_robust(RABBIT_URL)
    app.state.channel = await connection.channel()
    await app.state.channel.declare_queue(QUEUE, durable=True)
    async with httpx.AsyncClient(base_url=PAYMENT_URL, timeout=3) as client:
        app.state.payment = client
        checker = asyncio.create_task(check_pending_payments())
        yield
        checker.cancel()
    await connection.close()
    await app.state.db.close()


app = FastAPI(title="Order Service", lifespan=lifespan)


class OrderIn(BaseModel):
    item: str
    quantity: int = Field(gt=0)
    amount: int = Field(gt=0)  # testing only


@app.post("/orders", status_code=201)
async def create_order(data: OrderIn, idempotency_key: str = Header()):
    # insert, unless this key already exists
    row = await app.state.db.fetchrow(
        "INSERT INTO orders (idempotency_key, item, quantity, amount) "
        "VALUES ($1, $2, $3, $4) "
        "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
        idempotency_key, data.item, data.quantity, data.amount,
    )
    if row is None:  # a retry: return the existing order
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
