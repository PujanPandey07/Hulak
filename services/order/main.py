import itertools

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Order Service")

orders = {}                   # this service's private data (in memory for now)
next_id = itertools.count(1)  # 1, 2, 3, ...


class OrderIn(BaseModel):     # what the client is allowed to send
    item: str
    quantity: int = Field(gt=0)  # reject 0 or negative


@app.post("/orders", status_code=201)
def create_order(data: OrderIn):
    order_id = next(next_id)  # the server picks the ID, not the client
    orders[order_id] = {"id": order_id, **
                        data.model_dump(), "status": "created"}
    return orders[order_id]


@app.get("/orders")
def list_orders():
    return list(orders.values())


# YOUR PART: GET /orders/{order_id}
# return that order, or raise HTTPException(status_code=404, ...) if it doesn't exist
