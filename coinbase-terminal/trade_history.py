
from coinbase.rest import RESTClient
import json

KEY_FILE = "secrets/cdp_api_key.json"


def main():

    client = RESTClient(key_file=KEY_FILE)

    print("Fetching your Coinbase trade history...")

    try:

        response = client.get_fills(limit=10)

        data = response.to_dict()

        fills = data.get("fills", [])

        print("\n" + "=" * 70)
        print("             YOUR EXECUTED TRANSACTIONS")
        print("=" * 70)

        if not fills:
            print("\nNo executed trades found.")
            print("This is expected if you haven't traded yet.")
            return

        for fill in fills:

            print("\nTrade ID :", fill.get("trade_id"))
            print("Order ID :", fill.get("order_id"))
            print("Product  :", fill.get("product_id"))
            print("Side     :", fill.get("side"))
            print("Price    :", fill.get("price"))
            print("Quantity :", fill.get("size"))
            print("Fee      :", fill.get("commission"))
            print("Time     :", fill.get("trade_time"))

            print("-" * 70)

    except Exception as error:

        print("\nUnable to retrieve trade history.")
        print("Error:", error)


if __name__ == "__main__":
    main()
