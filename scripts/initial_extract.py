import json
import urllib.request

# Initial load: all EUR exchange rates since 1999-01-01 for USD, GBP, CHF and PLN
# URL = "https://api.frankfurter.dev/v2/rates?from=1999-01-01&base=eur&quotes=usd,gbp,chf,pln,zar,vnd"
URL = "https://api.frankfurter.dev/v2/rates?from=1999-01-01&base=eur&quotes=usd,cad"
OUTPUT_FILE_PATH = "initial_data.json"


def main():
    request = urllib.request.Request(URL, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        data = json.load(response)

    with open(OUTPUT_FILE_PATH, "w") as f:
        json.dump(data, f, indent=4)

    print(f"Wrote {len(data)} records to {OUTPUT_FILE_PATH}")


if __name__ == "__main__":
    main()
