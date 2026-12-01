
import asyncio
import json
import websockets

WS_URL = "wss://advanced-trade-ws.coinbase.com"


async def main():

    print("Connecting to Coinbase Level 2 feed...")

    try:

        async with websockets.connect(
            WS_URL,
            ping_interval=20,
            ping_timeout=20,
            open_timeout=15,
            max_size=None
        ) as ws:

            print("Connected successfully!")

            # Subscribe to BTC-USD order book
            subscription = {
                "type": "subscribe",
                "product_ids": ["BTC-USD"],
                "channel": "level2"
            }

            await ws.send(json.dumps(subscription))

            # Subscribe to heartbeats
            heartbeat = {
                "type": "subscribe",
                "product_ids": ["BTC-USD"],
                "channel": "heartbeats"
            }

            await ws.send(json.dumps(heartbeat))

            print("Subscribed to Level 2 and heartbeats.")
            print("\nWaiting for Coinbase messages...\n")

            count = 0

            while count < 10:

                message = await asyncio.wait_for(
                    ws.recv(),
                    timeout=20
                )

                data = json.loads(message)

                count += 1

                print("=" * 70)
                print(f"MESSAGE NUMBER: {count}")
                print("CHANNEL:", data.get("channel"))
                print("TYPE:", data.get("type"))

                # Inspect event-based responses
                for event in data.get("events", []):

                    print("EVENT TYPE:", event.get("type"))
                    print("PRODUCT:", event.get("product_id"))

                    updates = event.get("updates", [])

                    print("UPDATE COUNT:", len(updates))

                    if updates:
                        print("FIRST UPDATE:", updates[0])

                print("\nRAW RESPONSE:")
                print(json.dumps(data, indent=2)[:5000])

    except asyncio.TimeoutError:

        print("\nNo message received within 20 seconds.")

    except Exception as error:

        print("\nWEBSOCKET ERROR:")
        print(type(error).__name__, str(error))


if __name__ == "__main__":

    asyncio.run(main())
