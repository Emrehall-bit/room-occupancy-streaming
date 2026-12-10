# Canlı Oda Doluluğu Tespiti

Veri Analitiği dönem projesi. Python, sensör ölçümlerini Kafka’ya
gönderir. Spark MLlib, gelen ölçümlerden odanın dolu olup olmadığını
tahmin eder. Streamlit paneli sonuçları canlı gösterir.

## Veri seti

[UCI Occupancy Detection](https://archive.ics.uci.edu/dataset/357/occupancy+detection)
arşivini indirip proje kökündeki `data/` klasörüne çıkar.

- `datatraining.txt` — model eğitimi
- `datatest.txt` ve `datatest2.txt` — model değerlendirmesi




## Windows'ta çalıştırma

Docker Desktop'ı başlat. Aşağıdaki komutları proje klasöründe PowerShell ile çalıştır. Veri dosyaları `data/` klasöründe olmalı.

### 1. Kafka'yı başlat

```powershell
docker compose up -d kafka
```

Kafka açıldıktan sonra sensör mesajları için topic oluştur:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic occupancy.readings --partitions 1 --replication-factor 1
```

### 2. Python ortamını hazırla ve modeli eğit

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install kafka-python==2.2.10 streamlit
docker compose run --build --rm spark --master "local[2]" train_model.py
```

Eğitim sonunda iki test dosyası için F1 skoru yazdırılır. Model `models/occupancy` klasörüne kaydedilir.

### 3. Canlı demoyu çalıştır

**Birinci terminalde** Spark tahmin akışını başlat ve açık bırak:

```powershell
docker compose run --rm spark --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --repositories https://repo.maven.apache.org/maven2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 spark_read.py
```

**İkinci terminalde** paneli başlat:

```powershell
.\.venv\Scripts\python.exe -m streamlit run .\dashboard.py
```

Tarayıcıda [localhost:8501](http://localhost:8501) adresini aç. **Üçüncü terminalde** beş sensör ölçümü gönder:

```powershell
.\.venv\Scripts\python.exe .\producer.py
```

Panelde **İşlenen ölçüm** sayacı sayfayı elle yenilemeden 5 artar. Panel son doluluk tahminini, dolu olasılığını ve son ölçümlerin grafiğini gösterir.