# Canlı Oda Doluluğu Tespiti

Veri Analitiği dönem projesi. Python, sensör ölçümlerini Kafka’ya
gönderir. Spark MLlib, gelen ölçümlerden odanın dolu olup olmadığını
tahmin eder. Streamlit paneli sonuçları canlı gösterir.

## Veri seti

[UCI Occupancy Detection](https://archive.ics.uci.edu/dataset/357/occupancy+detection)
arşivini indirip proje kökündeki `data/` klasörüne çıkar.

- `datatraining.txt` — model eğitimi
- `datatest.txt` ve `datatest2.txt` — model değerlendirmesi