# PySpark Structured Streaming with Kafka
**Submitted by:**
* Adi Shacham - 212533301
* Hadar Beniflach - 212550982



Real-time data streaming project built with **PySpark 4.3.0 Structured Streaming**, **Apache Kafka** (Docker), and **Jupyter Notebook** on Windows.

The project contains two parts:
1. **Wikimedia Recent Changes Stream** — live ingestion from the Wikimedia EventStreams API into Kafka and `GROUP BY` aggregations in PySpark.
2. **Electric Vehicle Population Analysis** — standalone Python Kafka producer for a 150,482-row dataset and Structured Streaming aggregations (`complete` mode) in PySpark.

## Environment & Versions
- **OS:** Windows (with project-local Hadoop 3.5.0 `winutils.exe` and `hadoop.dll`, excluded from Git)
- **Python:** 3.11 (`.venv3.11`)
- **Java:** JDK 21
- **PySpark:** `4.3.0` (`org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`)
- **Kafka:** `apache/kafka:latest` running in Docker (`kafka_container`) on `localhost:9092`
- **Python packages:** `kafka-python==3.0.13`, `sseclient==0.0.27`, `requests==2.34.2`

## Project Structure
```text
.
├── README.md
├── ev_producer.py
├── ev_streaming_executed.ipynb
├── wikimedia/
│   ├── wikimedia_windows.ipynb
│   └── wikimedia_windows_executed.ipynb
└── screenshots/
    ├── wikimedia_kafka_console.png
    ├── wikimedia_groupby.png
    └── ev_top3.png
```

Excluded from Git (kept locally): `.env` (Wikimedia access token), `.venv*`, `input/*.csv`, `hadoop/`, `checkpoints/`, and `*.zip`.

## Part 1: Wikimedia Recent Changes Stream
- Reads live events using a personal token stored locally in `.env` as `WIKIMEDIA_ACCESS_TOKEN`.
- Publishes **100** JSON events to the Kafka topic `wikimedia_topic_1`.
- Runs `GROUP BY` streaming aggregations in `wikimedia/wikimedia_windows_executed.ipynb`.

### Results (100 messages)
**By `type`:**

| type | count |
| :--- | ---: |
| edit | 65 |
| categorize | 30 |
| log | 2 |
| new | 2 |
| NULL | 1 |

**By `user` (top 10):**

| user | count |
| :--- | ---: |
| Emijrpbot | 13 |
| JuanManuel Ascari | 9 |
| Tikina7945 | 8 |
| InternetArchiveBot | 6 |
| Bot-Jagwar | 4 |
| Danielyepezgarces | 4 |
| Baum64 | 4 |
| Rathfelder | 3 |
| Ishtiak Abdullah | 3 |
| RarBot | 2 |

### Screenshots
**Kafka console consumer (`wikimedia_topic_1:0:100`):**

![Wikimedia Kafka Console](screenshots/wikimedia_kafka_console.png)

**Spark `GROUP BY` tables (`user` and `type`):**

![Wikimedia GROUP BY Outputs](screenshots/wikimedia_groupby.png)

## Part 2: Electric Vehicle Population Streaming
- **Dataset:** `Electric_Vehicle_Population_Data.csv` (150,482 data rows, 17 columns; placed locally at `input/Electric_Vehicle_Population_Data.csv`, not committed).
- **Producer (`ev_producer.py`):** Standalone Python script reading the CSV via `csv.DictReader` (relative path, UTF-8) and sending all rows as JSON to the Kafka topic `electric_vehicles` on `localhost:9092`, flushing once at the end.
- **Consumer (`ev_streaming_executed.ipynb`):** Parses all 17 fields explicitly as strings and converts numeric columns with `try_cast` (empty strings become `NULL`). Consumes and writes the stream to the console (plus a `memory` sink sample for readable notebook output).
- **Aggregation:** Filters `Model Year == 2023` (the only year column in the dataset), groups by `City`, counts vehicles, orders descending (ties broken alphabetically by city name), limits to top 3, and outputs in `complete` mode.

### Results & Cross-Check
- **Kafka message count (`electric_vehicles`):** `150,482`
- **Rows consumed by Spark:** `150,482`
- **Top 3 cities (Model Year 2023):**

| City | count |
| :--- | ---: |
| Seattle | 5,610 |
| Bellevue | 2,088 |
| Tukwila | 1,773 |

Verified against a direct Python `csv.DictReader` count on the raw CSV (`CROSS-CHECK OK`).

### Screenshot
![EV Streaming Top 3 and Cross-Check](screenshots/ev_top3.png)

## How to Run Locally
1. Start Kafka via Docker on `localhost:9092` (`kafka_container`).
2. Create a Python 3.11 virtual environment and install dependencies:
   ```bash
   pip install pyspark==4.3.0 kafka-python==3.0.13 sseclient==0.0.27 requests==2.34.2 jupyter nbformat nbconvert
   ```
3. For Part 1, store your Wikimedia token locally in `.env` (`WIKIMEDIA_ACCESS_TOKEN=...`) and run `wikimedia/wikimedia_windows.ipynb`.
4. For Part 2, download `Electric_Vehicle_Population_Data.csv` into `input/` and run:
   ```bash
   python ev_producer.py
   ```
5. Open `ev_streaming_executed.ipynb` in Jupyter and run all cells.
