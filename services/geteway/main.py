import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response

# set by Docker Compose; the default is for running without Docker
ORDER_URL = os.getenv("ORDER_URL", "http://127.0.0.1:8000")


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with httpx.AsyncClient(base_url=ORDER_URL, timeout=5) as client:
        app.state.orders = client
        yield


app = FastAPI(title="API Gateway", lifespan=lifespan)


async def forward(request: Request, path: str) -> Response:
    """Pass the client's request to Order Service and return its reply."""
    try:
        reply = await request.app.state.orders.request(
            request.method,
            path,
            content=await request.body(),
            headers={
                "content-type": "application/json",
                "idempotency-key": request.headers.get("idempotency-key", ""),
            },
        )
    except httpx.ConnectError:       # couldn't reach Order
        raise HTTPException(503, "Order Service is unavailable")
    except httpx.TimeoutException:   # Order didn't answer in time
        raise HTTPException(504, "Order Service took too long")
    return Response(reply.content, reply.status_code, media_type="application/json")


@app.post("/orders")
async def create_order(request: Request, body: dict, idempotency_key: str = Header()):
    return await forward(request, "/orders")


@app.get("/orders")
async def list_orders(request: Request):
    return await forward(request, "/orders")


@app.get("/orders/{order_id}")
async def get_order(order_id: int, request: Request):
    return await forward(request, f"/orders/{order_id}")
