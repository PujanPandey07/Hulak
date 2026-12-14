import asyncio
import json
import os

import aio_pika
from dotenv import load_dotenv

load_dotenv()

RABBIT_URL = os.environ["RABBIT_URL"]
QUEUE = "order_created"           # work coming in
REPLY_QUEUE = "notification_sent"  # our report going back to Order


async def main():
    connection = await aio_pika.connect_robust(RABBIT_URL)
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)  # one message at a time
        queue = await channel.declare_queue(QUEUE, durable=True)
        # declare it here too, so a reply is never dropped for lack of a queue
        await channel.declare_queue(REPLY_QUEUE, durable=True)

        print("Notification Service waiting...")
        async with queue.iterator() as messages:
            async for message in messages:
                order = json.loads(message.body)
                await asyncio.sleep(3)  # pretend to send the email
                print(f"Email sent for order {order['id']}")

                # tell Order, without knowing where Order is
                await channel.default_exchange.publish(
                    aio_pika.Message(
                        body=json.dumps({"order_id": order["id"]}).encode(),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key=REPLY_QUEUE,
                )
                await message.ack()  # last: email sent AND reply handed over


asyncio.run(main())
