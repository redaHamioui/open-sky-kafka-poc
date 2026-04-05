# Air Traffic Analytics Architecture

## System Overview

This document describes the architecture of the real-time air traffic analysis system built with Kafka and Spark.

## Architecture Diagram

```
┌─────────────────┐
│   OpenSky API   │  ← Public REST API providing real-time aircraft data
│  (Data Source)  │
└────────┬────────┘
         │ HTTP/JSON
         ▼
┌─────────────────┐
│ Kafka Producer  │  ← Python script fetching data every 10 seconds
│  (Data Ingestion)│
└────────┬────────┘
         │ Kafka Protocol
         ▼
┌─────────────────────────┐
│     Apache Kafka        │  ← Message broker (topic: 'flights')
│   (Event Streaming)     │     Partitions: scalable consumption
│   Port: 9092            │
└────────┬────────────────┘
         │ Subscribe
         ▼
┌─────────────────────────┐
│ Spark Streaming Job     │  ← Real-time processing with Structured Streaming
│   (Data Processing)     │     Micro-batches every 10 seconds
│                         │
│  ┌───────────────────┐  │
│  │  Analytics Engine │  │
│  │ • Flights/country │  │
│  │ • Avg velocity    │  │
│  │ • High altitude   │  │
│  └───────────────────┘  │
└────────┬────────────────┘
         │ Console Output
         ▼
┌─────────────────────────┐
│   Real-time Analytics   │  ← Terminal output with statistics
│   (Visualization)       │
└─────────────────────────┘
```

## Component Roles

### 1. OpenSky API
**Purpose**: External data source providing real-time aircraft positions

**Data Provided**:
- ICAO 24-bit aircraft address (unique ID)
- Callsign (flight identifier)
- Origin country
- Position (latitude/longitude)
- Altitude (barometric and geometric)
- Velocity (ground speed in m/s)
- Heading (true track)

**Rate Limits**: Anonymous access allows limited requests per day

### 2. Kafka Producer (Python)
**Purpose**: Bridge between external API and streaming platform

**Responsibilities**:
- Poll OpenSky API at regular intervals (10s)
- Transform raw data to structured JSON
- Serialize and publish to Kafka topic
- Handle errors and retries gracefully

**Key Concepts Demonstrated**:
- Producer API usage
- JSON serialization
- Message keys for partitioning (by aircraft ID)
- Fault tolerance with retries

### 3. Apache Kafka
**Purpose**: Distributed event streaming platform

**Components**:
- **Zookeeper**: Coordination service (deprecated in Kafka 4.x, but still common)
- **Broker**: Handles message storage and delivery
- **Topic 'flights'**: Logical channel for aircraft data
- **Partitions**: Enable parallel processing (default: 1 for simplicity)

**Why Kafka?**
- Decouples producer from consumer
- Durable message storage
- Horizontal scalability
- High throughput for streaming

### 4. Spark Structured Streaming
**Purpose**: Scalable, fault-tolerant stream processing

**Key Features**:
- **Micro-batch execution**: Processes data in small batches (near real-time)
- **Exactly-once semantics**: Guaranteed delivery and processing
- **Declarative API**: SQL-like operations on streaming data
- **Stateful processing**: Maintains aggregation state across batches

**Analytics Implemented**:
1. **Flights per Country**: Aggregation using tumbling windows
2. **High Altitude Detection**: Filter flights > 10,000m with classification
3. **Velocity Statistics**: Global averages, medians, and maximums

## Data Flow

```
1. PRODUCE                          2. STORE                           3. PROCESS
┌─────────────┐                    ┌─────────────┐                    ┌─────────────┐
│ Fetch API   │───HTTP/JSON──────▶│ Kafka Topic │────Kafka Protocol─▶│  Spark DF   │
│ (10s cycle) │                    │ 'flights'   │                    │  Parse JSON │
└─────────────┘                    └─────────────┘                    └──────┬──────┘
                                                                              │
                                    ┌─────────────────────────────────────────┘
                                    │
                                    ▼
                         ┌─────────────────────┐
                         │   Transformations   │
                         │ • Filter nulls      │
                         │ • Cast types        │
                         │ • Add timestamps    │
                         └──────────┬──────────┘
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
           ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
           │   Window    │ │   Filter    │ │   Window    │
           │ Aggregate   │ │  Altitude   │ │ Aggregate   │
           │  by Country │ │   >10km     │ │  Velocity   │
           └──────┬──────┘ └──────┬──────┘ └──────┬──────┘
                  │               │               │
                  ▼               ▼               ▼
           ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
           │   Console   │ │   Console   │ │   Console   │
           │   Output    │ │   Output    │ │   Output    │
           └─────────────┘ └─────────────┘ └─────────────┘
```

## Design Decisions

### Why Kafka + Spark?
| Aspect | Without Kafka | With Kafka |
|--------|--------------|------------|
| Coupling | Tight (direct API→Spark) | Loose (buffered) |
| Fault Tolerance | Data loss on Spark crash | Persisted in Kafka |
| Scalability | Limited by API rate limits | Can scale consumers |
| Replay | Impossible | Can reprocess history |

### Windowing Strategy
- **Tumbling Windows**: 1-minute non-overlapping intervals
- **Trigger**: 10-second processing intervals
- **Output Mode**: Complete (shows full aggregation state)

### Partitioning
- **Producer Key**: Aircraft ID (icao24) ensures same aircraft always goes to same partition
- **Benefits**: Maintains per-aircraft ordering, enables parallel consumer processing

## Scalability Considerations

### Horizontal Scaling
```
Current (1 partition) → Future (N partitions)
                      
Single Consumer         Multiple Consumers
┌─────────────┐        ┌─────────────┐
│ Consumer 1  │        │ Consumer 1  │ Partition 0,1
│ (all data)  │        ├─────────────┤
└─────────────┘        │ Consumer 2  │ Partition 2,3
                       ├─────────────┤
                       │ Consumer 3  │ Partition 4,5
                       └─────────────┘
```

### Checkpointing
Spark maintains state in `CHECKPOINT_LOCATION` (`/tmp/spark-checkpoint`):
- Stores offset positions in Kafka
- Enables recovery from failures
- Allows query restarts without data loss

## Monitoring Points

| Component | Metric | How to Check |
|-----------|--------|--------------|
| Producer | Messages sent | Console logs, Kafka UI |
| Kafka | Lag per consumer | `kafka-consumer-groups.sh` |
| Spark | Processing rate | Spark UI (http://localhost:4040) |
| Spark | Query latency | Streaming query metrics |

## Potential Extensions

1. **Persistence**: Write results to Parquet/S3/HDFS instead of console
2. **Dashboard**: Replace console output with web dashboard (e.g., Streamlit)
3. **ML Integration**: Add anomaly detection using Spark MLlib
4. **Exactly-once to DB**: Use foreachBatch for transactional writes
