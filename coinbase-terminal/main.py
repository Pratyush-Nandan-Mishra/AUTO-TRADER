import asyncio
import json
import websockets

WS_URL = "wss://advanced-trade-ws.coinbase.com"


async def main():

    print("Connecting to Coinbase...")

    async with websockets.connect(WS_URL) as ws:

        print("Connected successfully!")

        subscription = {
            "type": "subscribe",
            "product_ids": ["BTC-USD"],
            "channel": "ticker"
        }

        await ws.send(json.dumps(subscription))

        print("Subscribed to BTC-USD")
        print("Waiting for market data...\n")

        async for message in ws:

            data = json.loads(message)

            print(data)


if __name__ == "__main__":
    asyncio.run(main())
