import itertools

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Order Service")

# Order only knows Notification's address, not its code
NOTIFY_URL = "http://localhost:8002/notify"

orders = {}
next_id = itertools.count(1)


class OrderIn(BaseModel):
    item: str
    quantity: int = Field(gt=0)


@app.post("/orders", status_code=201)
def create_order(data: OrderIn):
    order_id = next(next_id)
    orders[order_id] = {"id": order_id, **
                        data.model_dump(), "status": "created"}
    # call the other service and WAIT; give up after 5 seconds

    try:
        response = httpx.post(NOTIFY_URL, json=orders[order_id], timeout=5)
        response.raise_for_status()
    except httpx.HTTPError as exc:
        # order is fine, email isn't sent yet
        orders[order_id]["notification"] = "pending"
        print(f"Notification failed for order {order_id}: {exc}")
        # YOUR PART: what should happen here?

    return orders[order_id]


@app.get("/orders")
def list_orders():
    return list(orders.values())


@app.get("/orders/{order_id}")
def get_order(order_id: int):
    if order_id not in orders:
        raise HTTPException(status_code=404, detail="Order not found")
    return orders[order_id]
