import asyncio

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Payment Service")

payments = {}  # order_id -> payment; order_id doubles as the idempotency key


class PaymentIn(BaseModel):
    order_id: int
    amount: int = Field(gt=0)


@app.post("/payments")
async def pay(data: PaymentIn):
    if data.order_id in payments:      # retry: never charge twice
        return payments[data.order_id]

    # fake rule: more than 1000 is declined
    status = "declined" if data.amount > 1000 else "paid"
    payments[data.order_id] = {**data.model_dump(), "status": status}

    if data.amount == 999:             # test switch: charged, but reply is slow
        await asyncio.sleep(10)
    return payments[data.order_id]


@app.get("/payments/{order_id}")       # "what happened to this order?"
def get_payment(order_id: int):
    if order_id not in payments:
        raise HTTPException(404, "No payment for this order")
    return payments[order_id]
