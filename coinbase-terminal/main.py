
import asyncio
import json
import websockets

from decimal import Decimal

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

        print("Subscribed to BTC-USD\n")

        print("=" * 75)
        print("       COINBASE LIVE MARKET DATA")
        print("=" * 75)

        async for message in ws:

            data = json.loads(message)

            # Ignore messages that are not ticker events
            if data.get("channel") != "ticker":
                continue

            # Extract ticker information
            for event in data.get("events", []):

                for ticker in event.get("tickers", []):

                    price = Decimal(ticker["price"])
                    bid = Decimal(ticker["best_bid"])
                    ask = Decimal(ticker["best_ask"])

                    bid_quantity = Decimal(
                        ticker["best_bid_quantity"]
                    )

                    ask_quantity = Decimal(
                        ticker["best_ask_quantity"]
                    )

                    spread = ask - bid

                    print(f"""
Time       : {data.get('timestamp')}
Product    : {ticker['product_id']}
Price      : ${price:,.2f}
Best Bid   : ${bid:,.2f}
Best Ask   : ${ask:,.2f}
Spread     : ${spread:,.2f}
Bid Qty    : {bid_quantity}
Ask Qty    : {ask_quantity}
Sequence   : {data.get('sequence_num')}
{"-" * 75}
""")


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nMarket data connection stopped.")
