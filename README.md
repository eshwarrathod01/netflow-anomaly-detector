# NetFlow Anomaly Detection System

A real-time data engineering portfolio project demonstrating streaming data processing, anomaly detection, and alerting using Kafka and PySpark Structured Streaming.

## 🏗️ Architecture

This system simulates GNI (Global Network Infrastructure) team use case: detecting anomalous traffic patterns in network flow data.

```
┌─────────────────┐      ┌──────────────┐      ┌──────────────────┐      ┌─────────────────┐
│ Data Generator  │─────▶│    Kafka     │─────▶│ Stream Processor │─────▶│ Alert Consumer  │
│ (NetFlow Sim)   │      │ netflow-logs │      │   (PySpark)      │      │ (Print Alerts)  │
└─────────────────┘      └──────────────┘      └──────────────────┘      └─────────────────┘
                                                         │
                                                         ▼
                                                  ┌──────────────┐
                                                  │    Kafka     │
                                                  │anomaly-alerts│
                                                  └──────────────┘
```

### Components

1. **Data Generator** (`src/data_generator.py`)
   - Simulates NetFlow-like events with fields: `src_ip`, `dst_ip`, `bytes`, `timestamp`
   - Publishes JSON messages to Kafka topic `netflow-logs`
   - Injects anomalies every ~90 events (10x normal traffic to a single destination)

2. **Stream Processor** (`src/stream_processor.py`)
   - PySpark Structured Streaming application
   - Reads from `netflow-logs` topic
   - Aggregates traffic by destination IP in 1-minute tumbling windows
   - Detects anomalies using a threshold-based approach (> 100KB in 1 minute)
   - Outputs flagged anomalies to console and `anomaly-alerts` Kafka topic

3. **Alert Consumer** (`src/alert_consumer.py`)
   - Simple Kafka consumer reading from `anomaly-alerts`
   - Prints formatted alert messages to console
   - Example: `ALERT: High traffic detected for destination IP 192.168.1.5 at 2025-10-30T12:34:56Z`

4. **Infrastructure**
   - **Zookeeper**: Kafka coordination
   - **Kafka**: Message broker for streaming data
   - **Docker Compose**: Orchestrates all services

## 🚀 Quick Start

### Prerequisites

- Docker Desktop (Windows/Mac) or Docker + Docker Compose (Linux)
- At least 4GB RAM allocated to Docker

### Run the System

1. **Clone/Navigate to the project directory**
   ```powershell
   cd "d:\Netflix\Network Anomaly Detection System"
   ```

2. **Start all services with Docker Compose**
   ```powershell
   docker-compose up --build
   ```

   This will:
   - Start Zookeeper and Kafka
   - Build and start the data generator
   - Build and start the PySpark streaming processor
   - Build and start the alert consumer

3. **Watch the output**
   - **Data Generator**: You'll see log messages when anomalies are injected
   - **Stream Processor**: Console will display windowed aggregates and detected anomalies
   - **Alert Consumer**: Formatted alerts printed when anomalies are detected

### Example Output

**Data Generator Console:**
```
Starting data generator -> Kafka at kafka:9092, topic=netflow-logs
Injecting anomaly to 192.168.1.3
Injecting anomaly to 192.168.1.7
```

**Stream Processor Console:**
```
+-------------------+-------------------+-------------+------------+-------------------+
|window_start       |window_end         |dst_ip       |total_bytes |detected_at        |
+-------------------+-------------------+-------------+------------+-------------------+
|2025-10-30 12:15:00|2025-10-30 12:16:00|192.168.1.3  |156780      |2025-10-30 12:16:02|
|2025-10-30 12:16:00|2025-10-30 12:17:00|192.168.1.7  |142340      |2025-10-30 12:17:01|
+-------------------+-------------------+-------------+------------+-------------------+
```

**Alert Consumer Console:**
```
Listening for alerts on anomaly-alerts @ kafka:9092
ALERT: High traffic detected for destination IP 192.168.1.3 at 2025-10-30T12:16:00Z -> details: {'window_start': '2025-10-30 12:15:00', 'window_end': '2025-10-30 12:16:00', 'dst_ip': '192.168.1.3', 'total_bytes': 156780, 'timestamp': '2025-10-30T12:16:02'}
```

### Stopping the System

Press `Ctrl+C` in the terminal, then run:
```powershell
docker-compose down
```

To remove volumes (clean state):
```powershell
docker-compose down -v
```

## 📁 Project Structure

```
netflow-anomaly-detector/
├── config/                      # Configuration files (future: thresholds, model params)
├── models/                      # Statistical models & ML artifacts (future expansion)
├── notebooks/                   # Jupyter notebooks for exploration & analysis
├── src/
│   ├── data_generator.py        # Kafka producer - simulates NetFlow events
│   ├── stream_processor.py      # PySpark Structured Streaming job
│   ├── alert_consumer.py        # Kafka consumer - prints alerts
│   ├── Dockerfile               # Container for Python Kafka apps
│   └── Dockerfile.spark         # Container for PySpark streaming job
├── docker-compose.yml           # Orchestration for all services
└── README.md                    # This file
```

## 🔧 Configuration

### Environment Variables

Modify `docker-compose.yml` to adjust:

- **Data Generator**:
  - `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address (default: `kafka:9092`)
  - `TOPIC`: Output topic name (default: `netflow-logs`)

- **Stream Processor**:
  - `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address
  - `INPUT_TOPIC`: Input topic (default: `netflow-logs`)
  - `OUTPUT_TOPIC`: Anomaly alerts topic (default: `anomaly-alerts`)

- **Alert Consumer**:
  - `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address
  - `TOPIC`: Alerts topic (default: `anomaly-alerts`)

### Anomaly Detection Threshold

Edit `src/stream_processor.py`, line ~90:
```python
THRESHOLD_BYTES = 100000  # Adjust based on expected traffic
```

## 🧪 Testing & Development

### Run Components Locally (Without Docker)

1. **Start Kafka locally** (or use Docker for just Kafka):
   ```powershell
   docker-compose up zookeeper kafka
   ```

2. **Install Python dependencies**:
   ```powershell
   pip install kafka-python pyspark
   ```

3. **Run data generator**:
   ```powershell
   cd src
   python data_generator.py
   ```

4. **Run stream processor** (in another terminal):
   ```powershell
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 src/stream_processor.py
   ```

5. **Run alert consumer** (in another terminal):
   ```powershell
   python src/alert_consumer.py
   ```

## 📊 Future Enhancements

- **Advanced Anomaly Detection**: Implement proper 1-hour moving average + 3σ detection using stateful streaming
- **ML-based Detection**: Train a time-series model (LSTM, Isolation Forest) in `models/`
- **Grafana Dashboard**: Visualize metrics and alerts in real-time
- **Data Lake Integration**: Store raw NetFlow data in Parquet on S3/HDFS
- **Alerting Integrations**: Send alerts to Slack, PagerDuty, or email
- **Unit Tests**: Add pytest tests for data quality and detection logic
- **CI/CD Pipeline**: GitHub Actions for automated testing and deployment

## 🎯 Skills Demonstrated

- **Stream Processing**: Kafka, PySpark Structured Streaming
- **Data Engineering**: Event-driven architecture, windowed aggregations
- **Anomaly Detection**: Statistical methods (threshold-based, extensible to ML)
- **DevOps**: Docker, Docker Compose, containerization
- **Python**: kafka-python, PySpark DataFrame API
- **System Design**: Scalable real-time data pipeline architecture

## 📝 Notes

- This is a **portfolio project** for demonstration purposes
- Data is simulated; in production, you'd ingest real NetFlow/sFlow/IPFIX data
- Kafka runs in single-broker mode; production would use multi-broker clusters with replication
- PySpark runs in local mode; production would use a Spark cluster (Databricks, EMR, etc.)

## 📧 Contact

Built by Eshwar Kiran  for Netflix GNI Team Portfolio

---

**License**: MIT
