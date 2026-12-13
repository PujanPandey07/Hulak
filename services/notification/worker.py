import asyncio
import json

import aio_pika

RABBIT_URL = "amqp://hulak:hulak_dev@localhost:5672/"


async def main():
    connection = await aio_pika.connect_robust(RABBIT_URL)
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)  # one message at a time
        queue = await channel.declare_queue("order_created", durable=True)

        print("Notification Service waiting...")
        async with queue.iterator() as messages:
            async for message in messages:
                order = json.loads(message.body)  # bytes -> dict
                await asyncio.sleep(3)            # pretend to send the email
                print(f"Email sent for order {order['id']}")
                await message.ack()               # only after the work


asyncio.run(main())
