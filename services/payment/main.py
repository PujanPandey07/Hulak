import asyncio
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# Payment's own database: Order never connects here
DB_URL = "postgresql://payment_user:payment_dev@localhost:5441/payments"

SCHEMA = """
CREATE TABLE IF NOT EXISTS payments (
    order_id INT PRIMARY KEY,   -- one payment per order
    amount   INT NOT NULL,
    status   TEXT NOT NULL
)
"""


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await asyncpg.create_pool(DB_URL)
    await app.state.db.execute(SCHEMA)  # create the table if missing
    yield
    await app.state.db.close()


app = FastAPI(title="Payment Service", lifespan=lifespan)


class PaymentIn(BaseModel):
    order_id: int
    amount: int = Field(gt=0)


async def find_payment(order_id: int) -> dict:
    row = await app.state.db.fetchrow(
        "SELECT * FROM payments WHERE order_id = $1", order_id
    )
    if row is None:
        raise HTTPException(404, "No payment for this order")
    return dict(row)


@app.post("/payments")
async def pay(data: PaymentIn):
    # fake rule: more than 1000 is declined
    status = "declined" if data.amount > 1000 else "paid"

    # insert only if this order has no payment yet
    row = await app.state.db.fetchrow(
        "INSERT INTO payments (order_id, amount, status) VALUES ($1, $2, $3) "
        "ON CONFLICT (order_id) DO NOTHING RETURNING *",
        data.order_id, data.amount, status,
    )
    if row is None:  # retry: return the saved result, never charge twice
        return await find_payment(data.order_id)

    if data.amount == 999:  # test switch: saved, but the reply is slow
        await asyncio.sleep(10)
    return dict(row)


@app.get("/payments/{order_id}")
async def get_payment(order_id: int):
    return await find_payment(order_id)
