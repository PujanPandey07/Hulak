import time

from fastapi import FastAPI

app = FastAPI(title="Notification Service")


@app.post("/notify")
def notify(order: dict):
    time.sleep(3)  # pretend that sending an email is slow
    print(f"Email sent for order {order['id']}")
    return {"sent": True}
