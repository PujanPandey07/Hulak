import asyncio
import aio_pika

URL = "amqp://hulak:hulak_dev@localhost:5672/"


async def main():
    connection = await aio_pika.connect_robust(URL)
    async with connection:
        channel = await connection.channel()
        # give me one unacked message at a time
        await channel.set_qos(prefetch_count=1)
        queue = await channel.declare_queue("order_created", durable=True)

        print("Waiting for messages...")
        async with queue.iterator() as messages:
            async for message in messages:
                print("Received:", message.body.decode(),
                      "| redelivered:", message.redelivered)
                # pretend to send the notification
                await asyncio.sleep(10)
                print("Notification sent")
                await message.ack()   # "done, you can delete it"
                # YOUR PART: one line that acknowledges the message

asyncio.run(main())
