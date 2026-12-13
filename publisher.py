import asyncio
import aio_pika

URL = "amqp://hulak:hulak_dev@localhost:5672/"  # local credentials from compose


async def main():
    connection = await aio_pika.connect_robust(URL)
    async with connection:                       # closes the connection when done
        # a lightweight session on the connection
        channel = await connection.channel()
        # durable: the queue itself survives a broker restart
        await channel.declare_queue("order_created", durable=True)
        await channel.default_exchange.publish(
            aio_pika.Message(
                body=b"Order 101 created",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,  # save message to disk
            ),
            routing_key="order_created",         # default exchange: routes by queue name
        )
        print("Published")

asyncio.run(main())
