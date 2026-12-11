Mustafa Emre Hallı - B221202067

# Real-Time Room Occupancy Detection

This project predicts whether a room is occupied using temperature, humidity, light, and CO₂ measurements. A Python producer replays historical sensor readings through Kafka. Spark Structured Streaming applies a trained logistic regression model, writes predictions to PostgreSQL, and makes them available to a Grafana dashboard.

```text
UCI dataset → Python producer → Kafka → Spark MLlib → PostgreSQL → Grafana
                                   └→ Raw archive stream → PostgreSQL
```

The optional Group B stream stores the original Kafka messages independently of the prediction stream. An optional Streamlit dashboard displays predictions from Spark's CSV output.

## Technologies and Requirements

- Windows 10 or 11 and PowerShell
- Docker Desktop with Linux containers and Docker Compose enabled
- Python 3
- Apache Kafka 3.9.1
- Apache Spark 3.5.5 with MLlib and Structured Streaming
- PostgreSQL 16
- Grafana v13.4.0, the version used for the demo

## Setup and Demo

Run the following commands from the project directory in PowerShell.

### 1. Prepare the dataset

Download the [UCI Occupancy Detection dataset](https://archive.ics.uci.edu/dataset/357/occupancy+detection), extract it, and place the three files under `data/`.

```text
data/datatraining.txt
data/datatest.txt
data/datatest2.txt
```

The model uses temperature, relative humidity, light, and CO₂ as inputs. The target is `Occupancy`, where `0` means empty and `1` means occupied. The training pipeline assembles the four inputs into a feature vector and scales them using statistics calculated from the training set.

### 2. Configure the PostgreSQL password

Create a local environment file.

```powershell
Copy-Item .env.example .env
```

Open `.env` and set `OCCUPANCY_DB_PASSWORD` to your local database password. The `.env` file is excluded from Git.

### 3. Start the services

```powershell
docker compose up -d kafka postgres grafana
```

Once Kafka is ready, create the topic with one partition.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic occupancy.readings `
  --partitions 1 --replication-factor 1
```

### 4. Set up Python and train the model

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install kafka-python==2.2.10 streamlit
docker compose run --build --rm spark --master "local[2]" train_model.py
```

The training script fits the logistic regression pipeline on `datatraining.txt`, reports the occupied-class F1 score for both test files, and saves the model under `models/occupancy`. The dataset and the generated model are excluded from Git.

### 5. Configure Grafana

Open [Grafana](http://localhost:3001). Go to **Connections → Data sources → Add data source → PostgreSQL** and enter the following settings.

| Setting | Value |
|---|---|
| Host | `postgres:5432` |
| Database | `occupancy` |
| User | `occupancy` |
| Password | The value of `OCCUPANCY_DB_PASSWORD` in `.env` |
| SSL mode | `disable` |

Click **Save & test**. Then go to **Dashboards → New → Import dashboard**, upload [`grafana/real-time-room-occupancy.json`](grafana/real-time-room-occupancy.json), and select the PostgreSQL data source you just created.

The **Real-Time Room Occupancy** dashboard shows the cumulative number of processed readings, the latest occupancy prediction, and the occupied probability over time. The dashboard refreshes every five seconds. The chart uses `processed_at`, so replayed readings appear in the current time window while the original measurement time is retained in `event_time`.

### 6. Start the Spark prediction stream

Run the following command in a PowerShell terminal and leave it open.

```powershell
docker compose run --service-ports --rm spark `
  --master "local[2]" `
  --conf spark.jars.ivy=/tmp/ivy `
  --repositories https://repo.maven.apache.org/maven2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 `
  spark_read.py
```

Open the [Spark UI](http://localhost:4040) while the stream is running. The **Structured Streaming** tab shows the input rate and micro-batch duration.

The stream writes predictions to `public.occupancy_predictions` and CSV files under `output/predictions/`. The PostgreSQL writer tracks its progress in `output/checkpoints/postgres_predictions`. The `kafka_offset` primary key prevents duplicate inserts when records from the single-partition topic are reprocessed.

### 7. Replay 70 sensor readings

Open another PowerShell terminal and run the producer.

```powershell
.\.venv\Scripts\python.exe .\producer.py
```

The producer sends 70 consecutive readings from `datatest2.txt` to Kafka, approximately one per second. It prints the offset assigned to each message. To check the rows stored in PostgreSQL, run the following query.

```powershell
docker compose exec postgres psql -U occupancy -d occupancy -P pager=off -c "SELECT COUNT(*) AS prediction_count, MIN(kafka_offset), MAX(kafka_offset) FROM public.occupancy_predictions;"
```

## Group B: Raw Kafka Event Archive

`raw_archive.py` stores each original Kafka message value as `BYTEA` in `public.occupancy_raw_events`, along with its topic, partition, offset, and Kafka timestamp. It can run without the trained model and uses its own checkpoint.

Start the archive in a separate PowerShell terminal. Add `--service-ports` only if you want to open the archive's Spark UI and host port `4040` is free.

```powershell
docker compose run --rm spark `
  --master "local[2]" `
  --conf spark.jars.ivy=/tmp/ivy `
  --repositories https://repo.maven.apache.org/maven2 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 `
  raw_archive.py
```

On its first run, the archive reads the earliest records still available in Kafka. To verify that newly sent messages were saved, run the producer and compare its printed offsets with the offsets returned by the archive query.

```powershell
docker compose exec postgres psql -U occupancy -d occupancy -P pager=off -c "SELECT kafka_offset, kafka_timestamp, convert_from(raw_payload, 'UTF8') AS payload FROM public.occupancy_raw_events WHERE topic = 'occupancy.readings' ORDER BY kafka_offset DESC LIMIT 10;"
```

To check a specific run, filter the query using the offsets printed by that producer run. The composite key `(topic, partition, kafka_offset)` and `ON CONFLICT DO NOTHING` prevent duplicate inserts when events are reprocessed.

## Optional Streamlit Dashboard

With the prediction stream running, open another PowerShell terminal and run:

```powershell
.\.venv\Scripts\python.exe -m streamlit run .\dashboard.py
```

Open [Streamlit](http://localhost:8501) to view predictions from Spark's CSV output.

## Grafana Explore Query

Select the PostgreSQL data source in **Grafana → Explore** and run this query to inspect individual predictions.

```sql
SELECT
    processed_at AS "time",
    kafka_offset,
    occupancy_prediction,
    occupied_probability,
    temperature,
    humidity,
    light,
    co2
FROM public.occupancy_predictions
WHERE $__timeFilter(processed_at)
ORDER BY processed_at, kafka_offset;
```

## Results

| Test file | Records | Occupied-class F1 |
|---|---:|---:|
| `datatest.txt` | 2,665 | 97.09% |
| `datatest2.txt` | 9,752 | 98.31% |

During the 70-record replay, the cumulative prediction count increased from 100 to 170, and the dashboard showed an **Empty → Occupied → Empty** transition. A separate Group B check retrieved the original JSON payloads for Kafka offsets **240, 241, and 242**.

## Stop the Project

Press `Ctrl+C` in the terminals running the Spark streams or Streamlit. Then stop the Compose services.

```powershell
docker compose stop
```

This preserves the Docker volumes. Use `docker compose down -v` only when you intend to delete the project's stored data.