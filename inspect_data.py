import csv
from collections import Counter

sayac = Counter()

with open("data/datatraining.txt", encoding="utf-8", newline="") as dosya:
    okuyucu = csv.reader(dosya)
    next(okuyucu)  # Başlık satırını geç

    for satir in okuyucu:
        doluluk = satir[-1]  # Son sütun: Occupancy
        sayac[doluluk] += 1

print("Boş kayıt:", sayac["0"])
print("Dolu kayıt:", sayac["1"])