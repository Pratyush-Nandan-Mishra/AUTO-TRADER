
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

RENDER_INTERVAL = 0.5  # Dashboard refresh interval (500 ms)


# ==========================================
# APPLICATION STATE
# ==========================================

state = {
    "inr_balance": Decimal("0"),
    "fill_count": 0,
    "latest_fill": None,

    "order_books": {},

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
                ping_timeout=20,
                open_timeout=15,
                max_size=None
            ) as ws:

                state["public_status"] = "CONNECTED"

                # Subscribe to ticker
                ticker_subscription = {
                    "type": "subscribe",
                    "product_ids": PRODUCTS,
                    "channel": "ticker"
                }

                await ws.send(json.dumps(ticker_subscription))

                # Subscribe to Level 2 order book
                level2_subscription = {
                    "type": "subscribe",
                    "product_ids": PRODUCTS,
                    "channel": "level2"
                }

                await ws.send(json.dumps(level2_subscription))

                # Subscribe to heartbeats
                heartbeat_subscription = {
                    "type": "subscribe",
                    "product_ids": PRODUCTS,
                    "channel": "heartbeats"
                }

                await ws.send(json.dumps(heartbeat_subscription))

                async for message in ws:

                    data = json.loads(message)

                    channel = data.get("channel")

                    if channel == "ticker":

                        await queue.put(("market", data))

                    elif channel == "l2_data":

                        await queue.put(("level2", data))

        except asyncio.CancelledError:

            raise

        except Exception as error:

            state["public_status"] = "RECONNECTING"

            print(f"\nPublic feed error: {type(error).__name__}: {error}")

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



def process_level2_data(data):

    for event in data.get("events", []):

        product = event.get("product_id")
        event_type = event.get("type")

        if not product:
            continue

        # Create a book for this trading pair
        if product not in state["order_books"]:

            state["order_books"][product] = {
                "bids": {},
                "asks": {},
                "synced": False
            }

        book = state["order_books"][product]

        # A snapshot represents the complete book
        if event_type == "snapshot":

            book["bids"].clear()
            book["asks"].clear()

            book["synced"] = True

        # Ignore updates until we have a snapshot
        if not book["synced"]:
            continue

        # Apply price-level updates
        for update in event.get("updates", []):

            side = update.get("side")
            price = update.get("price_level")
            quantity = Decimal(
                update.get("new_quantity", "0")
            )

            if side == "bid":
                levels = book["bids"]

            elif side == "offer":
                levels = book["asks"]

            else:
                continue

            # Zero quantity means remove this price level
            if quantity == 0:

                levels.pop(price, None)

            else:

                # New quantity is the absolute quantity,
                # not an amount to add to the old quantity.
                levels[price] = quantity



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

    print("=" * 75)
    print("                    COINBASE TRADING TERMINAL")
    print("=" * 75)

    # ==========================================
    # ACCOUNT INFORMATION
    # ==========================================

    print("\n[ ACCOUNT INFORMATION ]")

    print(f"INR BALANCE       : Rs. {state['inr_balance']:.2f}")
    print(f"RECENT FILLS      : {state['fill_count']}")

    print("\n" + "-" * 75)

    # ==========================================
    # LIVE MARKET DATA
    # ==========================================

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

    print("\n" + "-" * 75)

    # ==========================================
    # ORDER BOOK
    # ==========================================

    print("[ BTC-USD ORDER BOOK ]")

    book = state["order_books"].get("BTC-USD")

    if book and book["synced"]:

        # Highest bid prices first
        bids = sorted(
            book["bids"].items(),
            key=lambda item: Decimal(item[0]),
            reverse=True
        )[:5]

        # Lowest ask prices first
        asks = sorted(
            book["asks"].items(),
            key=lambda item: Decimal(item[0])
        )[:5]

        print("\nBIDS (BUYERS)                       ASKS (SELLERS)")
        print("-" * 75)

        for i in range(5):

            bid_text = ""
            ask_text = ""

            if i < len(bids):

                bid_price, bid_qty = bids[i]

                bid_text = (
                    f"{Decimal(bid_price):,.2f} "
                    f"({bid_qty:.6f})"
                )

            if i < len(asks):

                ask_price, ask_qty = asks[i]

                ask_text = (
                    f"{Decimal(ask_price):,.2f} "
                    f"({ask_qty:.6f})"
                )

            print(f"{bid_text:<37} | {ask_text}")

        # ======================================
        # MARKET DEPTH
        # ======================================

        bid_depth = sum(
            (qty for _, qty in bids),
            Decimal("0")
        )

        ask_depth = sum(
            (qty for _, qty in asks),
            Decimal("0")
        )

        total_depth = bid_depth + ask_depth

        print("\n[ TOP 5 LEVEL MARKET DEPTH ]")

        print(f"Bid Quantity       : {bid_depth:.6f} BTC")
        print(f"Ask Quantity       : {ask_depth:.6f} BTC")

        if total_depth > 0:

            imbalance = (
                (bid_depth - ask_depth) / total_depth
            ) * 100

            print(f"Book Imbalance     : {imbalance:+.2f}%")

        else:

            print("Book Imbalance     : N/A")

    else:

        print("\nWaiting for order book snapshot...")

    print("\n" + "-" * 75)

    # ==========================================
    # PERSONAL TRADING ACTIVITY
    # ==========================================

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
        print(f"Fee                 : {fill.get('commission')}")

    else:

        print("\nNo executed transactions found.")

    print("\n" + "-" * 75)

    # ==========================================
    # CONNECTION STATUS
    # ==========================================

    print("[ CONNECTION STATUS ]")

    print(f"Public WebSocket    : {state['public_status']}")
    print(f"Private WebSocket   : {state['private_status']}")
    print("REST API            : CONNECTED")

    print("\n" + "=" * 75)
    print("Press CTRL + C to exit.")
    print("=" * 75)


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

    loop = asyncio.get_running_loop()

    last_render = loop.time()

    try:

        while True:

            try:

                # Wait for the next event or dashboard refresh
                timeout = max(
                    0,
                    RENDER_INTERVAL - (loop.time() - last_render)
                )

                event_type, data = await asyncio.wait_for(
                    queue.get(),
                    timeout=timeout
                )

                # Process the received event
                if event_type == "market":

                    process_market_data(data)

                elif event_type == "level2":

                    process_level2_data(data)

                elif event_type == "user":

                    process_user_data(data)

                # Process any additional pending events
                while not queue.empty():

                    event_type, data = queue.get_nowait()

                    if event_type == "market":

                        process_market_data(data)

                    elif event_type == "level2":

                        process_level2_data(data)

                    elif event_type == "user":

                        process_user_data(data)

            except asyncio.TimeoutError:

                pass

            # Refresh the dashboard at a controlled interval
            current_time = loop.time()

            if current_time - last_render >= RENDER_INTERVAL:

                render_dashboard()

                last_render = current_time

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
