
from coinbase.rest import RESTClient
import json

# Initialize Coinbase authenticated client
client = RESTClient(
    key_file="secrets/cdp_api_key.json"
)

print("Connecting to Coinbase account...")

try:
    # Retrieve account information
    response = client.get_accounts()

    # Convert response into a Python dictionary
    accounts_data = response.to_dict()

    print("\nSuccessfully authenticated!")
    print("=" * 60)
    print("       YOUR COINBASE ACCOUNT BALANCES")
    print("=" * 60)

    accounts = accounts_data.get("accounts", [])

    for account in accounts:

        currency = account.get("currency", "UNKNOWN")
        name = account.get("name", "UNKNOWN")

        balance = account.get("available_balance", {})

        available = balance.get("value", "0")

        print(f"""
Account  : {name}
Currency : {currency}
Available: {available}
{"-" * 60}
""")

    print("Account retrieval completed.")

except Exception as error:

    print("\nCoinbase connection failed.")
    print("Error:", error)
