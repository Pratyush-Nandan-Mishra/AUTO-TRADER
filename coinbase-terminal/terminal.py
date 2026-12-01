
import asyncio
import json
from decimal import Decimal

import websockets

from coinbase.rest import RESTClient
from coinbase.websocket import WSUserClient


# ==========================================
# CONFIGURATION
# ==========================================

KEY_FILE = "secrets/cdp_api_key.json"

WS_URL = "wss://advanced-trade-ws.coinbase.com"

PRODUCTS = ["BTC-USD", "ETH-USD"]


# ==========================================
# APPLICATION STATE
# ==========================================

state = {
    "inr_balance": Decimal("0"),
    "fill_count": 0,
    "latest_fill": None,

    "prices": {},

    "public_status": "CONNECTING",
    "private_status": "CONNECTING",

    "snapshot_orders": 0,
    "last_user_event": "WAITING",
    "last_user_time": "N/A"
}


# ==========================================
# INITIAL ACCOUNT DATA
# ==========================================

def load_account_data():

    client = RESTClient(key_file=KEY_FILE)

    accounts = client.get_accounts().to_dict()
    fills = client.get_fills(limit=10).to_dict()

    inr_balance = Decimal("0")

    for account in accounts.get("accounts", []):

        if account.get("currency") == "INR":

            balance = account.get("available_balance", {})
            inr_balance += Decimal(balance.get("value", "0"))

    fill_list = fills.get("fills", [])

    latest_fill = fill_list[0] if fill_list else None

    return inr_balance, len(fill_list), latest_fill


# ==========================================
# PUBLIC MARKET DATA
# ==========================================

async def public_feed(queue):

    while True:

        try:

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:

                state["public_status"] = "CONNECTED"

                # Subscribe to ticker
                ticker_subscription = {
                    "type": "subscribe",
                    "product_ids": PRODUCTS,
                    "channel": "ticker"
                }

                await ws.send(json.dumps(ticker_subscription))

                # Subscribe to heartbeats
                heartbeat_subscription = {
                    "type": "subscribe",
                    "product_ids": PRODUCTS,
                    "channel": "heartbeats"
                }

                await ws.send(json.dumps(heartbeat_subscription))

                async for message in ws:

                    data = json.loads(message)

                    if data.get("channel") == "ticker":

                        await queue.put(("market", data))

        except asyncio.CancelledError:
            raise

        except Exception as error:

            state["public_status"] = "RECONNECTING"
            print(f"\nPublic feed error: {error}")

            await asyncio.sleep(5)


# ==========================================
# PRIVATE ACCOUNT DATA
# ==========================================

async def private_feed(queue):

    loop = asyncio.get_running_loop()

    def on_message(message):

        try:

            data = json.loads(message)

            loop.call_soon_threadsafe(
                queue.put_nowait,
                ("user", data)
            )

        except Exception as error:

            print("Private message error:", error)

    client = WSUserClient(
        key_file=KEY_FILE,
        on_message=on_message
    )

    try:

        await client.open_async()

        await client.user_async(product_ids=PRODUCTS)

        state["private_status"] = "CONNECTED"

        await client.run_forever_with_exception_check_async()

    except asyncio.CancelledError:
        raise

    except Exception as error:

        state["private_status"] = "ERROR"
        print(f"\nPrivate feed error: {error}")

    finally:

        try:
            await client.close_async()
        except Exception as error:
            print("Private shutdown warning:", error)

        state["private_status"] = "DISCONNECTED"


# ==========================================
# EVENT PROCESSING
# ==========================================

def process_market_data(data):

    for event in data.get("events", []):

        for ticker in event.get("tickers", []):

            product = ticker.get("product_id")

            state["prices"][product] = {
                "price": ticker.get("price"),
                "bid": ticker.get("best_bid"),
                "ask": ticker.get("best_ask")
            }



def process_user_data(data):

    channel = data.get("channel")

    # Ignore subscription acknowledgements
    if channel != "user":
        return

    state["last_user_time"] = data.get(
        "timestamp", "N/A"
    )

    for event in data.get("events", []):

        event_type = event.get("type", "UNKNOWN")

        state["last_user_event"] = event_type.upper()

        if event_type == "snapshot":

            state["snapshot_orders"] = len(
                event.get("orders", [])
            )


# ==========================================
# TERMINAL DASHBOARD
# ==========================================

def render_dashboard():

    print("\033[2J\033[H", end="")

    print("=" * 65)
    print("                 COINBASE TRADING TERMINAL")
    print("=" * 65)

    print("\n[ ACCOUNT INFORMATION ]")

    print(f"INR BALANCE       : Rs. {state['inr_balance']:.2f}")

    print(f"RECENT FILLS      : {state['fill_count']}")

    print("\n" + "-" * 65)

    print("[ LIVE MARKET DATA ]")

    for product in PRODUCTS:

        ticker = state["prices"].get(product)

        if ticker:

            price = Decimal(ticker["price"])
            bid = Decimal(ticker["bid"])
            ask = Decimal(ticker["ask"])

            print(f"\n{product}")
            print(f"Last Price        : ${price:,.2f}")
            print(f"Best Bid          : ${bid:,.2f}")
            print(f"Best Ask          : ${ask:,.2f}")
            print(f"Spread            : ${ask - bid:,.2f}")

        else:

            print(f"\n{product}: Waiting for data...")

    print("\n" + "-" * 65)

    print("[ YOUR TRADING ACTIVITY ]")

    print(f"Initial Open Orders : {state['snapshot_orders']}")
    print(f"Latest User Event   : {state['last_user_event']}")
    print(f"Last Event Time     : {state['last_user_time']}")

    if state["latest_fill"]:

        fill = state["latest_fill"]

        print("\nLatest Historical Fill:")
        print(f"Product             : {fill.get('product_id')}")
        print(f"Side                : {fill.get('side')}")
        print(f"Price               : {fill.get('price')}")
        print(f"Quantity            : {fill.get('size')}")

    else:

        print("\nNo executed transactions found.")

    print("\n" + "-" * 65)

    print("[ CONNECTION STATUS ]")

    print(f"Public WebSocket    : {state['public_status']}")
    print(f"Private WebSocket   : {state['private_status']}")
    print("REST API            : CONNECTED")

    print("\n" + "=" * 65)
    print("Press CTRL + C to exit.")
    print("=" * 65)


# ==========================================
# MAIN APPLICATION
# ==========================================

async def main():

    print("Initializing Coinbase Trading Terminal...")

    # Retrieve initial account information
    balance, fill_count, latest_fill = await asyncio.to_thread(
        load_account_data
    )

    state["inr_balance"] = balance
    state["fill_count"] = fill_count
    state["latest_fill"] = latest_fill

    print("Account information loaded.")

    queue = asyncio.Queue()

    # Start both WebSocket connections
    public_task = asyncio.create_task(
        public_feed(queue)
    )

    private_task = asyncio.create_task(
        private_feed(queue)
    )

    try:

        while True:

            try:

                event_type, data = await asyncio.wait_for(
                    queue.get(),
                    timeout=1
                )

                if event_type == "market":
                    process_market_data(data)

                elif event_type == "user":
                    process_user_data(data)

            except asyncio.TimeoutError:
                pass

            render_dashboard()

    finally:

        public_task.cancel()
        private_task.cancel()

        await asyncio.gather(
            public_task,
            private_task,
            return_exceptions=True
        )


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("\nTrading terminal stopped.")
