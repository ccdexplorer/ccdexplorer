import datetime as dt

import httpx2 as httpx
from ccdexplorer.mongodb import Collections, MongoDB, CollectionsUtilities

from pymongo import ReplaceOne
from pymongo.collection import Collection
from ccdexplorer.env import COIN_MARKET_CAP_API_KEY

#: Seconds. httpx's 5 second default made every run fail from 2026-12-12 18:00
#: to 2026-12-16 21:40 while CoinMarketCap was slow to answer.
CMC_TIMEOUT = 20.0


def perform_market_position_update(context, mongodb: MongoDB) -> dict:
    url = "https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/latest?id=18031"
    context.log.info(f"Fetching data from {url}")
    # Your asset logic here
    headers = {
        "Accepts": "application/json",
        "X-CMC_PRO_API_KEY": COIN_MARKET_CAP_API_KEY,
    }
    result = {}
    with httpx.Client(headers=headers, timeout=CMC_TIMEOUT) as client:
        try:
            response = client.get(url)
        except httpx.TransportError as error:
            # Once. A source that stays down must still fail the run, or the
            # price goes stale with nobody told.
            context.log.info(f"Retrying CoinMarketCap after {type(error).__name__}")
            response = client.get(url)
        dct = {}
        if response.status_code == 200:
            result = response.json()
            result = result["data"]["18031"]

            context.log.info(f"Fetched data: {result}")
            dct: dict = result
            dct.update({"_id": "coinmarketcap_data"})
            if "id" in dct:
                dct["cmc_id"] = dct["id"]
                del dct["id"]

            db: dict[Collections, Collection] = mongodb.mainnet
            local_queue = []

            local_queue.append(
                ReplaceOne(
                    {"_id": "coinmarketcap_data"},
                    replacement=dct,
                    upsert=True,
                )
            )

            if len(local_queue) > 0:
                _ = db[Collections.helpers].bulk_write(local_queue)

            if "quote" in dct and "USD" in dct["quote"] and "price" in dct["quote"]["USD"]:
                dct = {
                    "_id": "USD/CCD",
                    "token": "CCD",
                    # A datetime, as the spot job writes it: this document is
                    # shared, and the API's price route formats the timestamp.
                    "timestamp": dt.datetime.fromisoformat(dct["last_updated"]),
                    "rate": dct["quote"]["USD"]["price"],
                    "source": "CoinMarketCap",
                }
                _ = mongodb.utilities[CollectionsUtilities.exchange_rates].replace_one(
                    {"_id": "USD/CCD"},
                    dct,
                    upsert=True,
                )

        else:
            context.log.info(f"{response.status_code} | {response.text}")
        return dct
