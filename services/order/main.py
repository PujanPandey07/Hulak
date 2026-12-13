import asyncio
import itertools
import json
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

RABBIT_URL = "amqp://hulak:hulak_dev@localhost:5672/"
QUEUE = "order_created"

orders = {}
seen_keys = {}  # idempotency key -> order id
next_id = itertools.count(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    connection = await aio_pika.connect_robust(RABBIT_URL)
    app.state.channel = await connection.channel()
    await app.state.channel.declare_queue(QUEUE, durable=True)
    yield
    await connection.close()


app = FastAPI(title="Order Service", lifespan=lifespan)


class OrderIn(BaseModel):
    item: str
    quantity: int = Field(gt=0)


@app.post("/orders", status_code=201)
async def create_order(data: OrderIn, idempotency_key: str = Header()):
    # a retry: return the existing order, create and publish nothing
    if idempotency_key in seen_keys:
        return orders[seen_keys[idempotency_key]]

    order_id = next(next_id)
    orders[order_id] = {"id": order_id, **
                        data.model_dump(), "status": "created"}
    seen_keys[idempotency_key] = order_id  # remember it BEFORE any await

    message = aio_pika.Message(
        body=json.dumps(orders[order_id]).encode(),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE)
    orders[order_id]["notification"] = "queued"

    # TEMPORARY: fake slowness for the test
    return orders[order_id]


@app.get("/orders")
def list_orders():
    return list(orders.values())


@app.get("/orders/{order_id}")
def get_order(order_id: int):
    if order_id not in orders:
        raise HTTPException(status_code=404, detail="Order not found")
    return orders[order_id]
