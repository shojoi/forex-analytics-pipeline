#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════
Forex Real-Time Producer - Confluent Cloud Kafka
═══════════════════════════════════════════════════════════════════

PURPOSE:
--------
Polls Currency Beacon API for real-time forex rates and publishes 
to Confluent Cloud Kafka topic for Flink SQL processing.

ARCHITECTURE:
-------------
Python Producer → forex-rates-raw-topic → Flink SQL → ClickPipes → ClickHouse

WHAT THIS DOES:
---------------
1. Reads configuration from kafka_config.yaml
2. Polls Currency Beacon API every N seconds (default: 60s)
3. Fetches USD exchange rates for 8 currencies
4. Publishes JSON messages to forex-rates-raw-topic
5. Handles errors, retries, and graceful shutdown

DEPENDENCIES:
-------------
- confluent-kafka: Kafka client library
- pyyaml: YAML config parser
- requests: HTTP client for Currency Beacon API

CONFIGURATION:
--------------
All settings in kafka_config.yaml:
- currency_beacon.api_key: Your Currency Beacon API key
- kafka.bootstrap_servers: Confluent Cloud Kafka endpoint
- kafka.sasl.username/password: Kafka API credentials
- producer.poll_interval_seconds: Polling frequency (default: 60s)

IMPORTANT:
-------------
Currency Beacon free tier: 5,000 requests/month (~166/day)
- At 60s interval: 1,440 requests/day (EXCEEDS FREE TIER!)
- Recommended: Set poll_interval_seconds to 300 (5 minutes)

USAGE:
------
python forex_producer.py

Press Ctrl+C to stop gracefully.

═══════════════════════════════════════════════════════════════════
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime
from typing import Dict, Any, Optional

import yaml
import requests
from confluent_kafka import Producer
from confluent_kafka.error import KafkaException
from dotenv import load_dotenv


# ═══════════════════════════════════════════════════════════════════
# LOGGING CONFIGURATION
# ═══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('forex_producer.log')
    ]
)
logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════════
# FOREX PRODUCER CLASS
# ═══════════════════════════════════════════════════════════════════

class ForexProducer:
    """
    Real-time Forex Producer for Confluent Cloud Kafka.
    
    Polls Currency Beacon API and publishes to forex-rates-raw-topic.
    """
    
    def __init__(self, config_path: str = 'kafka_config.yaml'):
        """
        Initialize producer with configuration.
        
        Args:
            config_path: Path to YAML configuration file
        """
        logger.info("═" * 70)
        logger.info("Forex Producer Starting...")
        logger.info("═" * 70)
        
        # Load environment variables from .env file
        load_dotenv()
        logger.info("✓ Environment variables loaded from .env file")
        
        self.running = True
        self.config = self._load_config(config_path)
        self.producer = self._create_producer()
        self.topic = 'forex_rates_raw_flink'  # Must match Flink table name
        self.messages_sent = 0
        self.errors_count = 0
        
        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info(f"✓ Producer initialized")
        logger.info(f"✓ Target topic: {self.topic}")
        logger.info(f"✓ Poll interval: {self.config['producer']['poll_interval_seconds']}s")
        logger.info(f"✓ Base currency: {self.config['currency_beacon']['base_currency']}")
        logger.info(f"✓ Target currencies: {', '.join(self.config['currency_beacon']['target_currencies'])}")
        logger.info("═" * 70)
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML file and substitute environment variables."""
        try:
            with open(config_path, 'r', encoding='utf-8') as f:
                config_content = f.read()
            
            # Substitute environment variables (${VAR_NAME} syntax)
            import re
            def replace_env_var(match):
                var_name = match.group(1)
                value = os.getenv(var_name)
                if value is None:
                    logger.error(f"✗ Environment variable {var_name} not found in .env file")
                    logger.error(f"   Please check your .env file and ensure {var_name} is set")
                    sys.exit(1)
                return value
            
            config_content = re.sub(r'\$\{([^}]+)\}', replace_env_var, config_content)
            config = yaml.safe_load(config_content)
            
            logger.info(f"✓ Configuration loaded from {config_path}")
            logger.info("✓ Environment variables substituted successfully")
            return config
        except FileNotFoundError:
            logger.error(f"✗ Configuration file not found: {config_path}")
            sys.exit(1)
        except yaml.YAMLError as e:
            logger.error(f"✗ Error parsing YAML configuration: {e}")
            sys.exit(1)
    
    def _create_producer(self) -> Producer:
        """Create Confluent Kafka Producer with Cloud configuration."""
        kafka_config = {
            'bootstrap.servers': self.config['kafka']['bootstrap_servers'],
            'security.protocol': 'SASL_SSL',
            'sasl.mechanism': self.config['kafka']['sasl']['mechanism'],
            'sasl.username': self.config['kafka']['sasl']['username'],
            'sasl.password': self.config['kafka']['sasl']['password'],
            'client.id': self.config['producer']['client_id'],
            # Producer optimization settings
            'acks': 'all',  # Wait for all in-sync replicas
            'compression.type': 'snappy',  # Compress messages
            'linger.ms': 10,  # Batch messages for 10ms
            'batch.size': 16384,  # Batch size in bytes
            'retries': 3,  # Retry failed sends
            'enable.idempotence': True  # Exactly-once semantics
        }
        
        try:
            producer = Producer(kafka_config)
            logger.info("✓ Kafka producer created successfully")
            return producer
        except KafkaException as e:
            logger.error(f"✗ Failed to create Kafka producer: {e}")
            sys.exit(1)
    
    def _fetch_rates(self) -> Optional[Dict[str, Any]]:
        """
        Fetch current exchange rates from Currency Beacon API.
        
        Returns:
            Dictionary with rate data or None if request fails
        """
        api_url = self.config['currency_beacon']['api_url']
        api_key = self.config['currency_beacon']['api_key']
        base = self.config['currency_beacon']['base_currency']
        symbols = ','.join(self.config['currency_beacon']['target_currencies'])
        
        endpoint = f"{api_url}/latest"
        params = {
            'api_key': api_key,
            'base': base,
            'symbols': symbols
        }
        
        try:
            response = requests.get(endpoint, params=params, timeout=10)
            response.raise_for_status()
            
            data = response.json()
            
            # Validate response structure
            if 'rates' not in data:
                logger.error(f"✗ Invalid API response: missing 'rates' field")
                return None
            
            logger.debug(f"✓ Fetched rates for {len(data['rates'])} currencies")
            return data
            
        except requests.exceptions.Timeout:
            logger.error("✗ API request timeout")
            self.errors_count += 1
            return None
        except requests.exceptions.RequestException as e:
            logger.error(f"✗ API request failed: {e}")
            self.errors_count += 1
            return None
        except json.JSONDecodeError as e:
            logger.error(f"✗ Failed to parse API response: {e}")
            self.errors_count += 1
            return None
    
    def _delivery_callback(self, err, msg):
        """
        Kafka delivery callback.
        
        Called once for each message to report delivery success/failure.
        """
        if err is not None:
            logger.error(f"✗ Message delivery failed: {err}")
            self.errors_count += 1
        else:
            logger.debug(
                f"✓ Message delivered to {msg.topic()} "
                f"[partition {msg.partition()}] at offset {msg.offset()}"
            )
    
    def _publish_message(self, data: Dict[str, Any]) -> bool:
        """
        Publish forex rate data to Kafka topic.
        
        Args:
            data: Rate data from Currency Beacon API
            
        Returns:
            True if publish initiated successfully, False otherwise
        """
        try:
            # Create message matching Flink table schema
            message = {
                'base': self.config['currency_beacon']['base_currency'],
                'date': data.get('date', ''),
                'rates': data.get('rates', {}),
                'producer_timestamp': datetime.utcnow().isoformat() + 'Z',
                'source': 'currencybeacon_streaming'
            }
            
            # Serialize to JSON
            message_json = json.dumps(message)
            
            # Publish to Kafka (async)
            self.producer.produce(
                topic=self.topic,
                value=message_json,
                callback=self._delivery_callback
            )
            
            # Poll to trigger callbacks
            self.producer.poll(0)
            
            self.messages_sent += 1
            logger.info(
                f"→ Published message #{self.messages_sent} to topic '{self.topic}' | "
                f"Rates: {len(message['rates'])} currencies | "
                f"Time: {message['producer_timestamp']}"
            )
            
            return True
            
        except Exception as e:
            logger.error(f"✗ Failed to publish message: {e}")
            self.errors_count += 1
            return False
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info("\n" + "═" * 70)
        logger.info("Received shutdown signal. Stopping producer...")
        logger.info("═" * 70)
        self.running = False
    
    def run(self):
        """
        Main producer loop.
        
        Continuously polls API and publishes to Kafka until interrupted.
        """
        poll_interval = self.config['producer']['poll_interval_seconds']
        
        logger.info("Starting producer loop...")
        logger.info(f"Press Ctrl+C to stop.\n")
        
        iteration = 0
        
        try:
            while self.running:
                iteration += 1
                logger.info(f"─" * 70)
                logger.info(f"Iteration #{iteration}")
                
                # Fetch rates from API
                data = self._fetch_rates()
                
                if data:
                    # Publish to Kafka
                    self._publish_message(data)
                else:
                    logger.warning("⚠ Skipping publish due to fetch failure")
                
                # Wait for next iteration
                if self.running:
                    logger.info(f"Sleeping for {poll_interval} seconds...")
                    time.sleep(poll_interval)
        
        except Exception as e:
            logger.error(f"✗ Unexpected error in producer loop: {e}")
            self.running = False
        
        finally:
            self._shutdown()
    
    def _shutdown(self):
        """Clean shutdown - flush pending messages and close producer."""
        logger.info("\n" + "═" * 70)
        logger.info("Shutting down producer...")
        logger.info("═" * 70)
        
        # Flush any pending messages (wait up to 10 seconds)
        logger.info("Flushing pending messages...")
        remaining = self.producer.flush(timeout=10)
        
        if remaining > 0:
            logger.warning(f" {remaining} messages failed to deliver")
        else:
            logger.info("✓ All messages delivered successfully")
        
        # Print summary statistics
        logger.info("─" * 70)
        logger.info("PRODUCER STATISTICS:")
        logger.info(f"  Messages sent: {self.messages_sent}")
        logger.info(f"  Errors: {self.errors_count}")
        logger.info(f"  Success rate: {(self.messages_sent / max(self.messages_sent + self.errors_count, 1)) * 100:.1f}%")
        logger.info("─" * 70)
        logger.info("Producer stopped.")
        logger.info("═" * 70)


# ═══════════════════════════════════════════════════════════════════
# MAIN ENTRY POINT
# ═══════════════════════════════════════════════════════════════════

def main():
    """Main entry point."""
    try:
        producer = ForexProducer()
        producer.run()
    except Exception as e:
        logger.error(f"✗ Fatal error: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
