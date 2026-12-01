
import json
from coinbase.websocket import WSUserClient

KEY_FILE = "secrets/cdp_api_key.json"


def on_message(message):

    try:
        data = json.loads(message)

        print("\n" + "=" * 65)
        print("         COINBASE PERSONAL ACCOUNT UPDATE")
        print("=" * 65)

        print(json.dumps(data, indent=4))

    except json.JSONDecodeError:
        print("Received message:", message)


def main():

    print("Connecting to your Coinbase account...")

    client = WSUserClient(
        key_file=KEY_FILE,
        on_message=on_message
    )

    try:

        client.open()

        print("Private WebSocket connected!")

        # Subscribe to BTC-USD account updates
        client.user(product_ids=["BTC-USD"])

        print("Subscribed to BTC-USD user channel.")
        print("Waiting for account updates...\n")

        client.run_forever_with_exception_check()

    except KeyboardInterrupt:
        print("\nMonitoring stopped by user.")

    except Exception as error:
        print("Connection error:", error)

    finally:
        try:
            client.close()
        except KeyboardInterrupt:
            pass
        except Exception as error:
            print("Shutdown warning:", error)

        print("Disconnected from Coinbase.")


if __name__ == "__main__":
    main()
