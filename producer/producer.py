"""
Kafka Producer for Air Traffic Data
====================================
This module fetches real-time flight data from the OpenSky API
and publishes it to a Kafka topic.

Learning objectives:
- Understanding Kafka producers
- Working with REST APIs
- JSON serialization
- Streaming data ingestion
"""

import json         # For converting Python objects to JSON strings
import time         # For adding delays (sleep) between API calls
import logging      # For printing messages with timestamps
from typing import Optional, Dict, List  # Type hints (helps IDE show what types to expect)

import requests     # For making HTTP calls to the OpenSky API
from kafka import KafkaProducer  # The Kafka client library to send messages
from kafka.errors import KafkaError  # For catching Kafka-related errors

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration - these are like "settings" for our program
# You can change these values without touching the code logic
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'  # Address of our Kafka broker (like a mailbox server)
KAFKA_TOPIC = 'flights'                      # The "mailbox" name where we put flight messages
OPENSKY_API_URL = 'https://opensky-network.org/api/states/all'  # The API endpoint (like a web address)
OPENSKY_CLIENT_ID = 'drjunks-api-client'     # Our "username" for the OpenSky API
OPENSKY_CLIENT_ROLE = 'OPENSKY_API_DEFAULT'  # Our permission level on the API
OPENSKY_CREDITS_PER_15MIN = 4000             # How many requests we can make per 15 minutes
FETCH_INTERVAL_SECONDS = 60  # Wait 60 seconds between each API call (~1 req/min to stay under 4000 credits/15min)

# Field mapping - OpenSky API returns data as a list of lists (array of arrays)
# Example: [["abc123", "AFR123", "France", ...], ["def456", "DLH456", "Germany", ...]]
# Each position in the inner list has a specific meaning
# We use this list to give names to each position (index 0 = icao24, index 1 = callsign, etc.)
# See full docs: https://opensky-network.org/apidoc/rest.html
OPENSKY_FIELDS = [
    'icao24',           # 0 - Unique aircraft ID (like a license plate for planes)
    'callsign',         # 1 - Flight number/name you see on airport screens
    'origin_country',   # 2 - Country where the plane is registered
    'time_position',    # 3 - When the position was recorded (Unix timestamp)
    'last_contact',     # 4 - Last time we heard from this plane
    'longitude',        # 5 - East-West position on Earth (GPS coordinate)
    'latitude',         # 6 - North-South position on Earth (GPS coordinate)
    'baro_altitude',    # 7 - Height measured by barometer (in meters)
    'on_ground',        # 8 - True if plane is on ground, False if flying
    'velocity',         # 9 - Speed of the plane (in meters/second)
    'true_track',       # 10 - Direction the plane is moving (0 = North, 90 = East)
    'vertical_rate',    # 11 - How fast it's climbing (+) or descending (-)
    'sensors',          # 12 - IDs of ground stations that saw this plane
    'geo_altitude',     # 13 - Height measured by GPS (in meters)
    'squawk',           # 14 - 4-digit code for air traffic control
    'spi',              # 15 - Special indicator for emergencies
    'position_source',  # 16 - How we got this position data
]


class FlightDataProducer:
    """
    A Kafka producer that fetches flight data from OpenSky API.
    
    This class demonstrates:
    - API rate limiting handling
    - Data transformation
    - Kafka message serialization
    - Error resilience
    """
    
    def __init__(
        self,
        bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
        topic: str = KAFKA_TOPIC
    ):
        """
        Initialize (set up) the Kafka producer.
        
        This is called automatically when we create a new FlightDataProducer object.
        It's like the "constructor" that prepares everything before we start working.
        
        Args:
            bootstrap_servers: The Kafka server address (like "localhost:9092")
            topic: The name of the Kafka "mailbox" where we send messages
        """
        self.topic = topic  # Store the topic name so we can use it later
        
        # Create the actual Kafka producer connection
        # This is like opening a phone line to the Kafka server
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,  # Where to connect
            
            # Kafka expects bytes, not Python objects. 
            # This function converts our Python dictionary to a JSON string, then to bytes
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            
            # If sending fails, try again up to 3 times (fault tolerance)
            retries=3,
            
            # Wait max 10 seconds for Kafka to say "I got your message"
            request_timeout_ms=10000,
        )
        logger.info(f"Connected to Kafka at {bootstrap_servers}")  # Tell user we're ready
    
    def fetch_flight_data(self, max_retries: int = 3) -> Optional[List[Dict]]:
        """
        Fetch flight data from the OpenSky API.
        
        This method:
        1. Calls the OpenSky API (like visiting a website programmatically)
        2. Handles authentication with our client ID
        3. Retries if we get rate-limited (HTTP 429 = "slow down!")
        4. Converts the raw data into a nice list of dictionaries
        
        Args:
            max_retries: How many times to retry if the API says "429 Too Many Requests"
            
        Returns:
            A list of flight dictionaries, or None if something went wrong
        """
        # Auth tuple: (username, password) - OpenSky only needs the client ID as username
        # The empty string '' is the password (OpenSky doesn't need one for this endpoint)
        auth = (OPENSKY_CLIENT_ID, '')
        
        # Try up to max_retries times if we get rate limited
        for attempt in range(max_retries):
            try:
                # Make the HTTP GET request to OpenSky API
                # This is like typing the URL in a browser, but programmatically
                response = requests.get(
                    OPENSKY_API_URL,    # The URL to call
                    auth=auth,          # Send our client ID for authentication
                    timeout=30          # Wait max 30 seconds for a response
                )
                
                # HTTP 429 = "Too Many Requests" - we're calling too fast
                # OpenSky limits us to 4000 requests per 15 minutes
                if response.status_code == 429:
                    # Exponential backoff: wait longer each time we retry
                    # Attempt 0: wait 1 second, Attempt 1: wait 2 seconds, Attempt 2: wait 4 seconds
                    backoff = 2 ** attempt  # 2^0=1, 2^1=2, 2^2=4
                    logger.warning(f"Rate limited (429), retrying in {backoff}s... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(backoff)   # Pause execution for 'backoff' seconds
                    continue              # Try again from the start of the loop
                
                # If we got here, we didn't get rate-limited
                # raise_for_status() will throw an error if HTTP status is 4xx or 5xx
                response.raise_for_status()
                
                # Parse the JSON response into a Python dictionary
                data = response.json()
                
                # Transform the raw API response into a list of nice dictionaries
                flights = []           # This will hold our cleaned-up flight data
                states = data.get('states', [])  # 'states' is the key OpenSky uses for flight list
                
                # Loop through each flight in the response
                for state in states:
                    if not state:      # Skip empty entries (some flights might have null data)
                        continue
                    
                    # Build a dictionary mapping field names to values
                    flight = {}        # Start with empty dictionary
                    for i, field in enumerate(OPENSKY_FIELDS):  # i = index, field = name
                        if i < len(state):   # Make sure we don't go past the list length
                            # Get the value and clean it up
                            value = state[i]
                            # Callsigns (flight names) often have trailing spaces - remove them
                            if isinstance(value, str):
                                value = value.strip()
                            flight[field] = value   # Add to our dictionary: flight["icao24"] = "abc123"
                        else:
                            flight[field] = None    # If data is missing, use None (null)
                    
                    # Add extra info that we create ourselves (not from API)
                    flight['fetch_timestamp'] = int(time.time())  # Current time as Unix timestamp
                    flight['source'] = 'opensky_api'                # Tag where this data came from
                    
                    flights.append(flight)  # Add this flight to our list
                
                logger.info(f"Fetched {len(flights)} flights from OpenSky API")
                return flights  # Success! Return the list of flights
                
            except requests.exceptions.RequestException as e:
                # Network errors: no internet, API is down, DNS issues, etc.
                logger.error(f"Failed to fetch flight data: {e}")
                if attempt < max_retries - 1:  # If we have retries left
                    time.sleep(2 ** attempt)   # Wait before retrying
                else:
                    return None  # Out of retries, give up
                    
            except json.JSONDecodeError as e:
                # The API returned something that's not valid JSON
                logger.error(f"Failed to parse API response: {e}")
                return None  # Can't recover from this, just give up
        
        # If we exhausted all retries without returning, log an error
        logger.error("Max retries exceeded for API fetch")
        return None
    
    def send_to_kafka(self, flights: List[Dict]) -> bool:
        """
        Send a list of flights to the Kafka topic.
        
        How it works:
        - Kafka messages have a KEY and a VALUE
        - KEY: The aircraft ID (icao24) - used for routing/partitioning
        - VALUE: The full flight data as JSON
        - We send all messages, then 'flush' to make sure they arrive
        
        Args:
            flights: List of flight dictionaries (from fetch_flight_data)
            
        Returns:
            True if all flights were sent successfully, False if some failed
        """
        success_count = 0  # Keep track of how many we sent successfully
        
        # Loop through each flight and send it individually
        for flight in flights:
            try:
                # Use the aircraft ID (icao24) as the message key
                # This ensures messages about the same plane go to the same Kafka partition
                key = flight.get('icao24', 'unknown').encode('utf-8')  # Convert string to bytes
                
                # Send the message to Kafka (this is non-blocking/async)
                # The producer will queue this message and send it in the background
                self.producer.send(
                    self.topic,    # Which "mailbox" to send to
                    key=key,       # The routing key (aircraft ID)
                    value=flight   # The actual data (will be converted to JSON bytes)
                )
                success_count += 1  # Count this as successful
                
            except KafkaError as e:
                # This catches Kafka-specific errors (broker down, connection lost, etc.)
                logger.error(f"Failed to send flight {flight.get('icao24')}: {e}")
        
        # IMPORTANT: flush() waits for all queued messages to actually be sent
        # Without this, messages might still be in memory when the program ends
        self.producer.flush()
        
        logger.info(f"INFO: Sent {success_count} flights to Kafka")
        return success_count == len(flights)  # True if all sent, False if some failed
    
    def run(self, interval: int = FETCH_INTERVAL_SECONDS):
        """
        Main loop - this is the "engine" that keeps the producer running.
        
        The flow:
        1. Fetch flights from OpenSky API
        2. Send them to Kafka
        3. Wait X seconds (to respect rate limits)
        4. Repeat forever (until user presses Ctrl+C)
        
        Args:
            interval: Seconds to wait between each API call (default: 60)
        """
        logger.info("Starting Flight Data Producer...")
        logger.info(f"Publishing to topic: {self.topic}")
        logger.info(f"Fetch interval: {interval} seconds")
        logger.info("Press Ctrl+C to stop")
        
        try:
            # Infinite loop - keeps running until we break out of it
            while True:
                # Step 1: Get fresh flight data from the API
                flights = self.fetch_flight_data()
                
                # Step 2: If we got data, send it to Kafka
                if flights:
                    self.send_to_kafka(flights)
                else:
                    logger.warning("No flight data available in this fetch")
            
                # Step 3: Wait before the next fetch (rate limiting protection)
                # OpenSky allows 4000 requests per 15 minutes
                # 60 seconds = 1 request per minute = 15 requests per 15 minutes (very safe!)
                time.sleep(interval)
                
        except KeyboardInterrupt:
            # This happens when user presses Ctrl+C
            logger.info("Stopping producer...")
        finally:
            # Clean up resources no matter how we exit
            self.close()
    
    def close(self):
        """
        Clean up and close the connection to Kafka.
        
        Always call this when you're done to:
        - Send any remaining messages in the queue
        - Close network connections properly
        - Free up system resources
        """
        if self.producer:  # Check if we actually have a producer (not None)
            self.producer.close()  # Close the connection
            logger.info("Kafka producer closed")


def main():
    """Entry point for the producer."""
    producer = FlightDataProducer()
    producer.run()


if __name__ == "__main__":
    main()
