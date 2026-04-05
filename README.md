# Real-Time Air Traffic Analysis with Kafka + Spark

A production-ready educational Big Data pipeline for analyzing real-time air traffic using Apache Kafka and Apache Spark Structured Streaming.

## Quick Start

```bash
# 1. Start Kafka infrastructure
cd docker && docker-compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Start the producer (Terminal 1)
python producer/producer.py

# 4. Start Spark streaming (Terminal 2)
python spark/streaming_job.py
```

## Architecture Overview

```
OpenSky API → Kafka Producer → Kafka Topic → Spark Streaming → Console Analytics
```

See `docs/architecture.md` for detailed architecture documentation.

## Prerequisites

Before starting, ensure you have the following installed:

### Required Software

- **Python 3.8+**
- **Docker & Docker Compose**
- **Java 11+** (required for PySpark - see installation below)
- **4GB+ RAM** available for Docker

### Java Installation (Required for Spark)

PySpark requires Java to run. Follow the instructions for your OS:

#### Ubuntu/Debian

```bash
# Install OpenJDK 11 (recommended)
sudo apt-get update
sudo apt-get install openjdk-11-jdk

# Verify installation
java -version
# Should show: openjdk version "11.0.x"

# Set JAVA_HOME (add to ~/.bashrc for persistence)
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH

# Verify JAVA_HOME
echo $JAVA_HOME
```

#### macOS

```bash
# Using Homebrew
brew install openjdk@11

# Verify
java -version

# Add to ~/.zshrc or ~/.bash_profile
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
```

#### Windows

1. Download OpenJDK 11 from [Adoptium](https://adoptium.net/)
2. Install and set environment variables:
   - `JAVA_HOME` = `C:\Program Files\Eclipse Adoptium\jdk-11...`
   - Add `%JAVA_HOME%\bin` to PATH

#### Verify Java Setup

```bash
# Both should work without errors
java -version
echo $JAVA_HOME
```

**⚠️ Important:** PySpark will fail with "Java not found" errors if Java is not installed or JAVA_HOME is not set.

## Installation

### 1. Clone and Navigate

```bash
cd air-traffic-bigdata
```

### 2. Start Kafka Infrastructure

The Docker Compose file includes Kafka and Zookeeper with auto-topic creation enabled:

```bash
cd docker
docker-compose up -d
```

Verify services are running:

```bash
# Check containers
docker ps

# Expected output:
# CONTAINER ID   IMAGE                    STATUS          PORTS
# xxxx           confluentinc/cp-kafka    Up 10 seconds   0.0.0.0:9092->9092/tcp
# xxxx           confluentinc/cp-zookeeper Up 10 seconds   2181/tcp
```

**Note:** The topic will be created automatically when the producer sends its first message.

### 3. Install Python Dependencies

Create a virtual environment (recommended) and install dependencies:

```bash
# Create virtual environment
python3 -m venv venv

# Activate it
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

**Note:** The first time you run Spark, it may take a few minutes to download the Kafka connector JAR (this is automatic).

## Running the Pipeline

### Terminal 1: Start the Producer

The producer fetches flight data from OpenSky API and sends to Kafka:

```bash
python producer/producer.py
```

**Expected output:**
```
2024-01-15 10:30:00 - INFO - Connected to Kafka at localhost:9092
2024-01-15 10:30:00 - INFO - Starting Flight Data Producer...
2024-01-15 10:30:00 - INFO - Publishing to topic: flights
2024-01-15 10:30:05 - INFO - Fetched 8502 flights from OpenSky API
2024-01-15 10:30:05 - INFO - Sent 8502/8502 flights to Kafka topic 'flights'
```

### Terminal 2: Start Spark Streaming

The streaming job consumes from Kafka and computes real-time analytics:

```bash
python spark/streaming_job.py
```

**Expected output:**
```
2024-01-15 10:31:00 - INFO - Air Traffic Analytics - Spark Streaming Job
2024-01-15 10:31:05 - INFO - Kafka stream configured
2024-01-15 10:31:05 - INFO - Started query: flights_per_country
2024-01-15 10:31:05 - INFO - Started query: high_altitude_flights
2024-01-15 10:31:05 - INFO - Started query: velocity_stats
```

### Sample Console Output

After ~30 seconds, you'll see analytics output:

#### Flights per Country
```
-------------------------------------------
Batch: 0
-------------------------------------------
+-------------------+-------------------+--------------+------------+---------------+----------------+------------------+
|window_start       |window_end           |origin_country|flight_count|unique_aircraft|avg_velocity_ms |avg_velocity_kmh  |
+-------------------+-------------------+--------------+------------+---------------+----------------+------------------+
|2024-01-15 10:30:00|2024-01-15 10:31:00|United States |2453        |1847           |234.5           |844.2             |
|2024-01-15 10:30:00|2024-01-15 10:31:00|China         |892         |721            |245.8           |884.9             |
|2024-01-15 10:30:00|2024-01-15 10:31:00|United Kingdom|412         |334            |218.3           |785.9             |
+-------------------+-------------------+--------------+------------+---------------+----------------+------------------+
```

#### High Altitude Flights (>10,000m)
```
-------------------------------------------
Batch: 0
-------------------------------------------
+-------------------+------+---------+--------------+---------------+--------+----------+-----------+--------------+
|detection_time     |icao24|callsign |origin_country|altitude_meters|velocity|longitude |latitude   |altitude_class|
+-------------------+------+---------+--------------+---------------+--------+----------+-----------+--------------+
|2024-01-15 10:30:15|abc123|AAL123   |United States |12145          |245.2   |-74.0059  |40.7128    |VERY_HIGH     |
|2024-01-15 10:30:15|def456|BAW456   |United Kingdom|11230          |238.5   |-0.1276   |51.5074    |HIGH          |
+-------------------+------+---------+--------------+---------------+--------+----------+-----------+--------------+
```

#### Velocity Statistics
```
-------------------------------------------
Batch: 0
-------------------------------------------
+-------------------+-------------------+---------------------+-----------------------+----------------+----------------+----------------+-------------+
|window_start       |window_end           |global_avg_velocity_ms|global_avg_velocity_kmh|median_velocity_kmh|max_velocity_kmh|total_flights   |
+-------------------+-------------------+---------------------+-----------------------+----------------+----------------+----------------+-------------+
|2024-01-15 10:30:00|2024-01-15 10:31:00|218.7                |787.3                  |756.2           |1045.3          |8502            |
+-------------------+-------------------+---------------------+-----------------------+----------------+----------------+----------------+-------------+
```

## Project Structure

```
air-traffic-bigdata/
├── docker/
│   └── docker-compose.yml      # Kafka + Zookeeper setup
├── producer/
│   └── producer.py               # Kafka producer (API → Kafka)
├── spark/
│   └── streaming_job.py        # Spark streaming consumer
├── docs/
│   └── architecture.md         # Detailed architecture docs
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## Analytics Explained

### 1. Flights per Country
Aggregates active flights by country of origin every minute.

**Use cases:**
- Identify busiest airspaces
- Regional traffic monitoring
- Capacity planning

### 2. High Altitude Detection
Identifies aircraft flying above 10,000 meters with classification:
- `HIGH`: 10,000m - 12,000m
- `VERY_HIGH`: > 12,000m

**Use cases:**
- Cruising altitude analysis
- Airspace stratification
- Fuel efficiency studies

### 3. Velocity Statistics
Computes global velocity metrics every minute:
- Average velocity (m/s and km/h)
- Median velocity
- Maximum velocity
- Total flight count

**Use cases:**
- Fleet performance analysis
- Route optimization
- Delay prediction

## Troubleshooting

### Issue: "Java not found" or "JAVA_HOME is not set" when running Spark

**Symptoms:**
```
Py4JJavaError: Java gateway process exited before sending its port number
RuntimeError: Java gateway process exited before sending its port number
```

**Solution:**

1. Verify Java is installed:
```bash
java -version
# Should show: openjdk version "11.0.x"
```

2. Set JAVA_HOME environment variable:

**Linux/macOS:**
```bash
# Find Java installation path
which java
readlink -f $(which java)  # Linux only

# Add to ~/.bashrc or ~/.zshrc
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64  # Adjust path
export PATH=$JAVA_HOME/bin:$PATH

# Reload configuration
source ~/.bashrc  # or source ~/.zshrc
```

**Windows:**
```
System Properties → Environment Variables → New System Variable
JAVA_HOME = C:\Program Files\Eclipse Adoptium\jdk-11...
Add %JAVA_HOME%\bin to PATH
```

3. Verify in Python:
```python
import os
print(os.environ.get('JAVA_HOME'))  # Should show path
```

### Issue: "NoClassDefFoundError: org/apache/spark/sql/kafka010/KafkaSourceProvider"

**Symptoms:**
```
Failed to find data source: kafka
java.lang.ClassNotFoundException: org.apache.spark.sql.kafka010.KafkaSourceProvider
```

**Solution:**
This error means the Kafka connector JAR wasn't loaded. The streaming_job.py is configured to auto-download it. If it fails:

1. Check your internet connection (Maven Central must be accessible)
2. Clear the Ivy cache and retry:
```bash
rm -rf ~/.ivy2/cache/org.apache.spark
python spark/streaming_job.py
```

3. As a manual alternative, you can still use spark-submit:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark/streaming_job.py
```

### Issue: "Topic 'flights' not found" when starting Spark

**Symptoms:**
```
ERROR - Cannot read from topic 'flights' - topic does not exist
```

**Solution:**

1. **Start the producer first** - The topic is auto-created when the first message is sent:
```bash
# Terminal 1: Start producer first
python producer/producer.py

# Wait for first message (10 seconds), then start Spark
python spark/streaming_job.py
```

2. Check if Kafka is running:
```bash
docker ps | grep kafka
```

3. Manually create the topic if needed:
```bash
docker exec kafka kafka-topics --create \
  --topic flights \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### Issue: "No brokers available" from producer

**Symptoms:**
```
kafka.errors.NoBrokersAvailable: NoBrokersAvailable
```

**Solution:**

1. Wait 15-20 seconds after `docker-compose up` for Kafka to fully start

2. Check Kafka logs:
```bash
docker logs kafka
```

3. Restart the infrastructure:
```bash
cd docker
docker-compose down
docker-compose up -d
```

4. Verify network connectivity:
```bash
# From inside the Kafka container
docker exec -it kafka bash
kafka-broker-api-versions --bootstrap-server localhost:9092
```

### Issue: "Connection refused" from producer

**Symptoms:**
```
ConnectionRefusedError: [Errno 111] Connection refused
```

**Solution:**
- Verify Kafka container is running: `docker ps`
- Wait 10-15 seconds after docker-compose for full startup
- Check if topic exists: `docker exec kafka kafka-topics --list --bootstrap-server localhost:9092`

### Issue: Spark SQL AnalysisException or "Table not found"

**Symptoms:**
```
AnalysisException: Table or view not found
```

**Cause:** No data in Kafka yet

**Solution:** Start the producer first, wait 10 seconds for data to arrive, then start Spark.

### Issue: OpenSky API rate limits

**Symptom:** HTTP 429 errors or empty responses

**Solution:** The producer handles this gracefully. If persistent:
```python
# In producer.py, increase interval:
FETCH_INTERVAL_SECONDS = 30  # instead of 10
```

### Issue: "Failed to construct kafka consumer" or SSL errors

**Symptoms:**
```
Failed to construct kafka consumer
org.apache.kafka.common.config.ConfigException
```

**Solution:**
This is usually a network configuration issue between Spark and Kafka. Ensure:
1. `KAFKA_ADVERTISED_LISTENERS` is set to `PLAINTEXT://localhost:9092` in docker-compose.yml
2. No firewall blocking port 9092
3. You're running Spark on the same machine as Docker (or adjust the bootstrap server address)

## Stopping the Pipeline

```bash
# 1. Stop producer (Ctrl+C in Terminal 1)
# 2. Stop Spark streaming (Ctrl+C in Terminal 2)

# 3. Stop Kafka infrastructure
cd docker
docker-compose down

# (Optional) Remove all data
docker-compose down -v
```

## Extending the Project

### Add Persistence

Replace console output with file sink in `streaming_job.py`:

```python
query = (
    flights_per_country
    .writeStream
    .outputMode("complete")
    .format("parquet")
    .option("path", "/tmp/flight-analytics")
    .option("checkpointLocation", "/tmp/checkpoint")
    .start()
)
```

### Add Database Sink

```python
# Write to PostgreSQL
def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/analytics") \
        .option("dbtable", "flight_stats") \
        .option("user", "user") \
        .option("password", "pass") \
        .mode("append") \
        .save()

query = flights_per_country.writeStream \
    .foreachBatch(write_to_postgres) \
    .start()
```

### Enable Spark UI

Access Spark UI at http://localhost:4040 when streaming job is running to see:
- Streaming query statistics
- Task execution
- DAG visualization

## API Reference

### OpenSky API

This project uses the [OpenSky Network API](https://opensky-network.org/apidoc/rest.html) which provides free, real-time aircraft position data.

**Rate Limits:**
- Anonymous: Limited requests per day
- Authenticated: Higher limits (add credentials to producer.py)

## Learning Resources

### Kafka Concepts
- Topics & Partitions
- Producers & Consumers
- Offsets & Consumer Groups
- Replication & Fault Tolerance

### Spark Streaming Concepts
- Micro-batch processing
- Windowing & Watermarks
- Stateful operations
- Checkpointing for fault tolerance

## License

Educational project for learning Big Data streaming technologies.

## Contributing

This is a teaching project. Modifications and improvements are encouraged for educational purposes.

---

**Happy Learning!** If you encounter issues, check the troubleshooting section or review the architecture documentation in `docs/architecture.md`.
# open-sky-kafka-poc
