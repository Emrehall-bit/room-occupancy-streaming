import csv
import json
import time
from itertools import islice

from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092")

try:
    with open("data/datatest2.txt", encoding="utf-8", newline="") as dosya:
        okuyucu = csv.reader(dosya)
        next(okuyucu)  # Sütun başlıklarını geç

        for satir in islice(okuyucu, 1348, 1418):
            zaman, sicaklik, nem, isik, co2 = satir[1:6]
            mesaj = {
                "event_time": zaman,
                "temperature": float(sicaklik),
                "humidity": float(nem),
                "light": float(isik),
                "co2": float(co2),
            }

            sonuc = producer.send(
                "occupancy.readings", value=json.dumps(mesaj).encode("utf-8")
            ).get(timeout=10)

            print(f"Gönderildi | ölçüm zamanı: {zaman} | Kafka offset: {sonuc.offset}")
            time.sleep(1)
finally:
    producer.close()