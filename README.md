# Canlı Oda Doluluğu Tespiti

Bu proje sensör ölçümlerini Kafka üzerinden alır, Spark MLlib ile oda doluluğunu tahmin eder, sonuçları PostgreSQL’e yazar ve Grafana ile görselleştirir.

Akış:

```text
Kafka → Spark MLlib → PostgreSQL → Grafana
```

Streamlit paneli de Spark’ın CSV çıktısından canlı tahmin özetini gösterir.

## Gereksinimler

- Windows 10/11
- Docker Desktop (Linux containers ve Compose açık)
- Python 3
- Git

## Windows’ta sıfırdan kurulum

> Aşağıdaki komutları proje kökünde PowerShell ile çalıştırın.

### 1. Veriyi hazırlayın

UCI Occupancy Detection veri setini [UCI arşivinden](https://archive.ics.uci.edu/dataset/357/occupancy+detection) indirin ve dosyaları `data/` klasörüne koyun:

```text
data/datatraining.txt
data/datatest.txt
data/datatest2.txt
```

`data/` ve eğitilmiş `models/` klasörü Git tarafından yok sayılır.

### 2. PostgreSQL parolasını ayarlayın

Örnek ortam dosyasını kopyalayarak proje kökünde yerel `.env` dosyasını oluşturun:

```powershell
Copy-Item .env.example .env
```

`.env` dosyasını açıp yalnızca yerel PostgreSQL parolanızı girin:

```env
OCCUPANCY_DB_PASSWORD=<yerel PostgreSQL parolanız>
```

Değişken adı tam olarak `OCCUPANCY_DB_PASSWORD` olmalıdır. `.gitignore` içindeki `.env` ve `.env.*` kuralları bu dosyayı Git dışında tutar. Gerçek parolayı README’ye, Compose dosyasına veya terminal çıktısına yazmayın.

### 3. Servisleri başlatın

```powershell
docker compose up -d kafka postgres grafana
```

Kafka topic’ini tek partition olarak oluşturun:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic occupancy.readings `
  --partitions 1 --replication-factor 1
```

### 4. Python ortamını ve Spark imajını hazırlayın

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install kafka-python==2.2.10 streamlit
docker compose build spark
```

Modeli eğitin. Bu komut kayıtlı modeli `models/occupancy` altına yazar:

```powershell
docker compose run --build --rm spark --master "local[2]" train_model.py
```

### 5. Grafana PostgreSQL veri kaynağını ekleyin

Tarayıcıda [http://localhost:3001](http://localhost:3001) adresini açın ve Grafana’da **Connections → Data sources → Add data source → PostgreSQL** yolunu izleyin.

Bağlantı alanları:

```text
Host:     postgres:5432
Database: occupancy
User:     occupancy
Password: .env içindeki OCCUPANCY_DB_PASSWORD değeri
SSL mode: disable
```

**Save & test** sonucunda `Database Connection OK` görülmelidir.

### 6. Grafana dashboard’unu içe aktarın

Teslim paketindeki [`grafana/real-time-room-occupancy.json`](grafana/real-time-room-occupancy.json) dosyası, `Real-Time Room Occupancy` dashboard’unun taşınabilir dışa aktarımıdır. Grafana’da **Dashboards → New → Import dashboard** yolunu açın, JSON dosyasını seçin ve import ekranında PostgreSQL veri kaynağınızı seçin. Dashboard’da şu paneller korunur:

- İşlenen Ölçüm
- Son Doluluk Tahmini
- Dolu olasılığı (%)

JSON, yerel Grafana datasource UID’sine bağlı değildir; başka bir Grafana kurulumuna aktarılırken PostgreSQL veri kaynağı yeniden seçilebilir.

### 7. Spark tahmin akışını başlatın

İlk PowerShell terminalinde komutu çalıştırın ve terminali açık bırakın:

```powershell
docker compose run --service-ports --rm spark `
  --master "local[2]" `
  --conf spark.jars.ivy=/tmp/ivy `
  --repositories https://repo.maven.apache.org/maven2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 `
  spark_read.py
```

Spark UI’ı [http://localhost:4040](http://localhost:4040) adresinde açabilirsiniz. UI, Spark konteyneri çalıştığı sürece erişilebilir.

Spark tahminleri `output/predictions/` altına CSV olarak ve PostgreSQL’de `occupancy_predictions` tablosuna yazılır. PostgreSQL için ayrı checkpoint `output/checkpoints/postgres_predictions` kullanılır. Kafka topic’i tek partition olduğu için `kafka_offset` benzersiz anahtardır; yeniden işlenen offset’ler çift yazılmaz.

### 8. İsteğe bağlı Streamlit panelini açın

İkinci PowerShell terminalinde:

```powershell
.\.venv\Scripts\python.exe -m streamlit run .\dashboard.py
```

Panel [http://localhost:8501](http://localhost:8501) adresinde açılır.

### 9. 70 kayıtlık demoyu çalıştırın

Spark akışı çalışırken üçüncü PowerShell terminalinde:

```powershell
.\.venv\Scripts\python.exe .\producer.py
```

`producer.py`, `data/datatest2.txt` dosyasındaki 1348–1417 indeks aralığından 70 ölçümü `occupancy.readings` topic’ine gönderir. Kafka offset’leri producer çıktısında görünür; parola hiçbir çıktıda gösterilmez.

PostgreSQL’e yazılan kayıtları kontrol etmek için:

```powershell
docker compose exec postgres psql -U occupancy -d occupancy -c `
  "SELECT COUNT(*) AS prediction_count, MIN(kafka_offset), MAX(kafka_offset) FROM occupancy_predictions;"
```

## Grafana Explore sorguları

Grafana **Explore** ekranında PostgreSQL veri kaynağını seçip ilk sorgu olarak şunu çalıştırın:

```sql
SELECT
  processed_at AS "time",
  occupancy_prediction,
  occupied_probability,
  temperature,
  humidity,
  light,
  co2,
  kafka_offset
FROM occupancy_predictions
WHERE $__timeFilter(processed_at)
ORDER BY processed_at;
```

Doluluk geçişlerini görmek için:

```sql
SELECT
  processed_at AS "time",
  CASE WHEN occupancy_prediction = 1 THEN 'Dolu' ELSE 'Boş' END AS durum,
  occupied_probability,
  kafka_offset
FROM occupancy_predictions
WHERE $__timeFilter(processed_at)
ORDER BY processed_at;
```

## Doğrulanan demo sonucu

Test edilen son sürümde Grafana’daki tahmin sayacı 100’den 170’e çıktı, 70 yeni Kafka ölçümü PostgreSQL’e yazıldı ve doluluk durumunda `Boş → Dolu → Boş` geçişi görüldü.

## Durdurma

Servisleri durdurmak için:

```powershell
docker compose stop
```

Bu komut volume’ları silmez. `docker compose down -v` kullanmayın; bu proje verilerini ve Grafana/PostgreSQL volume’larını kaldırır.
