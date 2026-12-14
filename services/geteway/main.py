from contextlib import asynccontextmanager
import asyncio
from wsgiref import headers

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
import os
from dotenv import load_dotenv

load_dotenv()

ORDER_URL = "http://127.0.0.1:8000"  # only the gateway needs to know this


@asynccontextmanager
async def lifespan(app: FastAPI):
    # one shared client reuses connections; give up after 5 seconds
    async with httpx.AsyncClient(base_url=ORDER_URL, timeout=5) as client:
        app.state.orders = client
        yield


app = FastAPI(title="API Gateway", lifespan=lifespan)


async def forward(request: Request, path: str) -> Response:
    """Send the client's request to Order Service and pass the reply back."""
    try:
        reply = await request.app.state.orders.request(
            request.method,                  # GET, POST, ...
            path,
            content=await request.body(),    # body, unchanged
            headers={
                "content-type": "application/json",
                # pass the client's key through; empty for GET requests
                "idempotency-key": request.headers.get("idempotency-key", ""),
            },
        )
    except httpx.ConnectError:               # nothing is listening
        raise HTTPException(503, "Order Service is unavailable")
    except httpx.TimeoutException:   # Order didn't answer in time
        # 504 = Gateway Timeout
        raise HTTPException(504, "Order Service took too long")

    return Response(reply.content, reply.status_code, media_type="application/json")


@app.post("/orders")
async def create_order(request: Request, body: dict, idempotency_key: str = Header()):
    # Header() makes Swagger ask for the key
    return await forward(request, "/orders")


@app.get("/orders")
async def list_orders(request: Request):
    return await forward(request, "/orders")


@app.get("/orders/{order_id}")
async def get_order(order_id: int, request: Request):
    return await forward(request, f"/orders/{order_id}")
