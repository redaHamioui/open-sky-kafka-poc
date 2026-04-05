"""
Spark Structured Streaming Job for Air Traffic Analysis
=========================================================
This module consumes flight data from Kafka and performs
real-time analytics using Spark Structured Streaming.

Learning objectives:
- Kafka integration with Spark (automatic JAR loading)
- Structured Streaming concepts (micro-batches, watermarking)
- Real-time aggregations with windowing
- Data transformation with DataFrames

Prerequisites:
- Java 11+ must be installed and JAVA_HOME configured
- Docker must be running with Kafka container
- Run: cd docker && docker-compose up -d
"""

import logging
import time
import subprocess
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, count, approx_count_distinct, col, window, from_json, 
    schema_of_json, current_timestamp, when,
    expr, to_json, struct, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, BooleanType, LongType, FloatType
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "flights"
CHECKPOINT_LOCATION = "/tmp/spark-checkpoint"

# Window duration for aggregations
WINDOW_DURATION = "1 minute"  # Tumbling window
SLIDE_DURATION = "30 seconds"  # For sliding windows (optional)


def create_spark_session(app_name: str = "AirTrafficAnalytics") -> SparkSession:
    """
    Create and configure a Spark session with Kafka support.
    
    The Kafka connector JAR is automatically loaded via Maven coordinates,
    eliminating the need for manual spark-submit --packages configuration.
    
    Args:
        app_name: Name of the Spark application
        
    Returns:
        Configured SparkSession instance with Kafka support
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        # Auto-download Kafka connector from Maven Central (no manual JAR needed)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.shuffle.partitions", "4")  # Reduce for local dev
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_LOCATION)
        .getOrCreate()
    )
    
    # Set log level to WARN to reduce noise
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info(f"Spark session created: {app_name}")
    logger.info(f"Spark version: {spark.version}")
    logger.info("Kafka connector loaded automatically via spark.jars.packages")
    
    return spark


def define_flight_schema() -> StructType:
    """
    Define the schema for OpenSky flight data.
    
    This schema maps the JSON structure produced by the Kafka producer
    to a typed DataFrame schema.
    
    Returns:
        StructType representing flight data
    """
    return StructType([
        StructField("icao24", StringType(), True),           # Aircraft ID
        StructField("callsign", StringType(), True),           # Flight callsign
        StructField("origin_country", StringType(), True),     # Country
        StructField("time_position", LongType(), True),        # Timestamp
        StructField("last_contact", LongType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("baro_altitude", DoubleType(), True),      # Altitude (meters)
        StructField("on_ground", BooleanType(), True),
        StructField("velocity", DoubleType(), True),           # Speed (m/s)
        StructField("true_track", DoubleType(), True),         # Heading
        StructField("vertical_rate", DoubleType(), True),      # Climb rate
        StructField("sensors", StringType(), True),
        StructField("geo_altitude", DoubleType(), True),       # GPS altitude
        StructField("squawk", StringType(), True),
        StructField("spi", BooleanType(), True),
        StructField("position_source", LongType(), True),
        StructField("fetch_timestamp", LongType(), True),
        StructField("source", StringType(), True),
    ])


def check_kafka_topic_exists(bootstrap_servers: str, topic: str, timeout: int = 30) -> bool:
    """
    Check if a Kafka topic exists before attempting to read from it.
    
    This function uses the kafka-topics.sh script or kafka-topics command
    to verify topic existence. It waits for the topic to be available
    with a configurable timeout.
    
    Args:
        bootstrap_servers: Kafka bootstrap server address (e.g., "localhost:9092")
        topic: Topic name to check
        timeout: Maximum seconds to wait for topic
        
    Returns:
        True if topic exists, False otherwise
    """
    logger.info(f"Checking if Kafka topic '{topic}' exists...")
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        try:
            # Use docker exec to run kafka-topics inside the container
            result = subprocess.run(
                [
                    "docker", "exec", "kafka", 
                    "kafka-topics", "--bootstrap-server", bootstrap_servers,
                    "--list"
                ],
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode == 0 and topic in result.stdout:
                logger.info(f"Topic '{topic}' found!")
                return True
            else:
                logger.warning(f"Topic '{topic}' not found yet. Retrying...")
                time.sleep(2)
                
        except subprocess.TimeoutExpired:
            logger.warning("Timeout checking topic, retrying...")
            time.sleep(2)
        except FileNotFoundError:
            logger.error("Docker command not found. Is Docker installed?")
            return False
        except Exception as e:
            logger.warning(f"Error checking topic: {e}, retrying...")
            time.sleep(2)
    
    logger.error(f"Topic '{topic}' not found after {timeout} seconds")
    logger.info(f"Available topics: {result.stdout if 'result' in locals() else 'unknown'}")
    return False


def read_from_kafka(spark: SparkSession, schema: StructType) -> Optional:
    """
    Read streaming data from Kafka topic.
    
    This function first verifies that the Kafka topic exists,
    then configures the streaming DataFrame reader.
    
    Args:
        spark: SparkSession instance
        schema: Schema for parsing JSON values
        
    Returns:
        DataFrame representing the streaming input, or None if topic not found
    """
    # Step 1: Verify topic exists before reading
    if not check_kafka_topic_exists(KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC):
        logger.error(f"Cannot read from topic '{KAFKA_TOPIC}' - topic does not exist")
        logger.info("Hint: Make sure the producer is running and has sent at least one message")
        logger.info("Or: Run 'docker exec kafka kafka-topics --create --topic flights --bootstrap-server localhost:9092'")
        return None
    
    logger.info(f"Reading from Kafka topic: {KAFKA_TOPIC}")
    logger.info(f"Bootstrap servers: {KAFKA_BOOTSTRAP_SERVERS}")
    
    # Step 2: Configure Kafka streaming source
    # The Kafka connector provides these columns automatically:
    # - key, value (binary), topic, partition, offset, timestamp
    df = (
        spark
        .readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")  # Only process new data
        .option("failOnDataLoss", "false")    # Continue if data is lost
        .load()
    )
    
    # Step 3: Parse the JSON payload from Kafka
    # The 'value' column contains the raw JSON bytes from the producer
    parsed_df = (
        df
        .select(
            col("timestamp").alias("kafka_timestamp"),
            from_json(col("value").cast("string"), schema).alias("flight")
        )
        .select("kafka_timestamp", "flight.*")
    )
    
    logger.info("Kafka stream configured successfully")
    logger.info("Waiting for data from producer...")
    return parsed_df


def compute_analytics(df):
    """
    Compute various real-time analytics on the flight data.
    
    Analytics implemented:
    1. Flights per country (aggregation)
    2. Average velocity by country
    3. High altitude detection (>10,000m)
    
    Args:
        df: Input DataFrame with flight data
        
    Returns:
        Tuple of (country_stats, high_altitude_flights, velocity_stats)
    """
    # ================================
    # Analytics 1: Flights per Country
    # ================================
    flights_per_country = (
        df
        .filter(col("origin_country").isNotNull())
        .groupBy(
            window(current_timestamp(), WINDOW_DURATION),
            col("origin_country")
        )
        .agg(
            count("*").alias("flight_count"),
            approx_count_distinct("icao24").alias("unique_aircraft"),
            avg("velocity").alias("avg_velocity_ms")
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("origin_country"),
            col("flight_count"),
            col("unique_aircraft"),
            col("avg_velocity_ms"),
            # Convert m/s to km/h for readability
            (col("avg_velocity_ms") * 3.6).alias("avg_velocity_kmh")
        )
    )
    
    # =================================
    # Analytics 2: High Altitude Flights
    # =================================
    # Detect flights above 10,000 meters
    HIGH_ALTITUDE_THRESHOLD = 10000  # meters
    
    high_altitude_flights = (
        df
        .filter(
            (col("geo_altitude").isNotNull()) & 
            (col("geo_altitude") > HIGH_ALTITUDE_THRESHOLD)
        )
        .select(
            current_timestamp().alias("detection_time"),
            col("icao24"),
            col("callsign"),
            col("origin_country"),
            col("geo_altitude").alias("altitude_meters"),
            col("velocity"),
            col("longitude"),
            col("latitude"),
            # Classify altitude levels
            when(col("geo_altitude") > 12000, "VERY_HIGH")
            .when(col("geo_altitude") > 10000, "HIGH")
            .otherwise("CRUISE")
            .alias("altitude_class")
        )
    )
    
    # =================================
    # Analytics 3: Global Velocity Stats
    # =================================
    velocity_stats = (
        df
        .filter(col("velocity").isNotNull())
        .groupBy(window(current_timestamp(), WINDOW_DURATION))
        .agg(
            avg("velocity").alias("global_avg_velocity_ms"),
            expr("percentile_approx(velocity, 0.5)").alias("median_velocity_ms"),
            expr("max(velocity)").alias("max_velocity_ms"),
            count("*").alias("total_flights")
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("global_avg_velocity_ms"),
            (col("global_avg_velocity_ms") * 3.6).alias("global_avg_velocity_kmh"),
            (col("median_velocity_ms") * 3.6).alias("median_velocity_kmh"),
            (col("max_velocity_ms") * 3.6).alias("max_velocity_kmh"),
            col("total_flights")
        )
    )
    
    return flights_per_country, high_altitude_flights, velocity_stats


def start_streaming_queries(
    flights_per_country,
    high_altitude_flights,
    velocity_stats,
    output_mode: str = "complete"
):
    """
    Start streaming queries with console output.
    
    Args:
        flights_per_country: DataFrame with country aggregation
        high_altitude_flights: DataFrame with high altitude detections
        velocity_stats: DataFrame with velocity statistics
        output_mode: "complete", "append", or "update"
        
    Returns:
        List of StreamingQuery handles
    """
    queries = []
    
    # Query 1: Flights per country (complete mode for aggregation)
    query1 = (
        flights_per_country
        .writeStream
        .queryName("flights_per_country")
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .trigger(processingTime="10 seconds")
        .start()
    )
    queries.append(query1)
    logger.info("Started query: flights_per_country")
    
    # Query 2: High altitude flights (append mode for new detections)
    query2 = (
        high_altitude_flights
        .writeStream
        .queryName("high_altitude_flights")
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 10)
        .trigger(processingTime="10 seconds")
        .start()
    )
    queries.append(query2)
    logger.info("Started query: high_altitude_flights")
    
    # Query 3: Velocity statistics (complete mode)
    query3 = (
        velocity_stats
        .writeStream
        .queryName("velocity_stats")
        .outputMode(output_mode)
        .format("console")
        .option("truncate", False)
        .option("numRows", 10)
        .trigger(processingTime="10 seconds")
        .start()
    )
    queries.append(query3)
    logger.info("Started query: velocity_stats")
    
    return queries


def main():
    """
    Main entry point for the Spark streaming application.
    
    Sets up the streaming pipeline:
    1. Create Spark session
    2. Read from Kafka
    3. Parse and transform data
    4. Compute analytics
    5. Output to console
    """
    logger.info("=" * 60)
    logger.info("Air Traffic Analytics - Spark Streaming Job")
    logger.info("=" * 60)
    
    # Step 1: Initialize Spark
    spark = create_spark_session()
    
    # Step 2: Define schema
    schema = define_flight_schema()
    
    # Step 3: Read from Kafka
    raw_df = read_from_kafka(spark, schema)
    
    if raw_df is None:
        logger.error("Failed to initialize Kafka stream")
        return
    
    # Step 4: Compute analytics
    flights_per_country, high_altitude, velocity_stats = compute_analytics(raw_df)
    
    # Step 5: Start streaming queries
    queries = start_streaming_queries(
        flights_per_country,
        high_altitude,
        velocity_stats
    )
    
    logger.info("All streaming queries started")
    logger.info("Monitoring air traffic in real-time...")
    logger.info("Press Ctrl+C to stop")
    
    # Step 6: Wait for termination
    try:
        # Wait for any query to terminate
        for query in queries:
            query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming queries...")
        for query in queries:
            query.stop()
        logger.info("All queries stopped")
    finally:
        spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
