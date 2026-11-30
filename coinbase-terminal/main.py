
import asyncio
import json
import websockets

from decimal import Decimal

WS_URL = "wss://advanced-trade-ws.coinbase.com"


async def main():

    print("Connecting to Coinbase...")

    async with websockets.connect(WS_URL) as ws:

        print("Connected successfully!")

        # Subscribe to BTC-USD market trades
        subscription = {
            "type": "subscribe",
            "product_ids": ["BTC-USD"],
            "channel": "market_trades"
        }

        await ws.send(json.dumps(subscription))

        print("Subscribed to BTC-USD market trades\n")

        print("=" * 80)
        print("             COINBASE LIVE TRADE MONITOR")
        print("=" * 80)

        # Continuously receive trade messages
        async for message in ws:

            data = json.loads(message)

            # Process only market trade messages
            if data.get("channel") != "market_trades":
                continue

            # Extract events
            for event in data.get("events", []):

                event_type = event.get("type", "unknown")

                for trade in event.get("trades", []):

                    # Extract trade information
                    trade_id = trade["trade_id"]
                    product = trade["product_id"]

                    price = Decimal(trade["price"])
                    size = Decimal(trade["size"])

                    side = trade["side"]
                    trade_time = trade["time"]

                    # Calculate transaction value
                    trade_value = price * size

                    # Display trade
                    print(f"""
Trade ID   : {trade_id}
Product    : {product}
Time       : {trade_time}
Event      : {event_type}
Price      : ${price:,.2f}
Quantity   : {size} BTC
Side       : {side} (MAKER)
Value      : ${trade_value:,.2f}
{"-" * 80}
""")


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nTrade monitoring stopped.")
