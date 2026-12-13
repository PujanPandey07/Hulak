import itertools
import json
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import asyncio

RABBIT_URL = "amqp://hulak:hulak_dev@localhost:5672/"
QUEUE = "order_created"

orders = {}
next_id = itertools.count(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    connection = await aio_pika.connect_robust(RABBIT_URL)  # once, at startup
    app.state.channel = await connection.channel()
    await app.state.channel.declare_queue(QUEUE, durable=True)
    yield                      # the app handles requests here
    await connection.close()   # on shutdown


app = FastAPI(title="Order Service", lifespan=lifespan)


class OrderIn(BaseModel):
    item: str
    quantity: int = Field(gt=0)


@app.post("/orders", status_code=201)
async def create_order(data: OrderIn):
    order_id = next(next_id)
    orders[order_id] = {"id": order_id, **
                        data.model_dump(), "status": "created"}

    message = aio_pika.Message(
        body=json.dumps(orders[order_id]).encode(),     # dict -> JSON -> bytes
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,  # survive a broker restart
    )
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE)

    # YOUR PART: record on this order that the notification is queued
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE)
    orders[order_id]["notification"] = "queued"

    await asyncio.sleep(10)   # must be ABOVE return, or it never runs
    return orders[order_id]


@app.get("/orders")
def list_orders():
    return list(orders.values())


@app.get("/orders/{order_id}")
def get_order(order_id: int):
    if order_id not in orders:
        raise HTTPException(status_code=404, detail="Order not found")
    return orders[order_id]
