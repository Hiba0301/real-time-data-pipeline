import requests
from kafka import KafkaProducer
import pandas as pd
import json
import time

# Configuration Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Liste des symboles à suivre
symbols_to_track = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT"]

# Initialiser le DataFrame
columns = ["symbol", "priceChangePercent", "lastPrice", "volume", "quoteVolume", "timestamp"]
df = pd.DataFrame(columns=columns)

def fetch_binance_data():
    global df
    url = "https://api.binance.com/api/v3/ticker/24hr"

    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
    except requests.RequestException:
        return

    for item in data:
        if item['symbol'] in symbols_to_track:
            entry = {
                "symbol": item['symbol'],
                "priceChangePercent": float(item['priceChangePercent']),
                "lastPrice": float(item['lastPrice']),
                "volume": float(item['volume']),
                "quoteVolume": float(item['quoteVolume']),
                "timestamp": time.time()
            }

            # Envoyer vers Kafka (sans affichage)
            producer.send("scraped-data", value=entry)

            # Ajouter au DataFrame
            df = pd.concat([df, pd.DataFrame([entry])], ignore_index=True)

if __name__ == "__main__":
    while True:
        fetch_binance_data()

        # Afficher uniquement le DataFrame (dernier snapshot)
        print("\n📊 Derniers cours crypto :")
        print(df.tail(4))

        time.sleep(5)
