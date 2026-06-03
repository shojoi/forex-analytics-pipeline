"""
Currency Beacon API Extractor
Extracts data from Currency Beacon API and loads into PostgreSQL raw tables.
"""

import os
import json
import logging
from datetime import datetime
from typing import Dict, List, Optional, Any
import requests
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()


class CurrencyBeaconExtractor:
    """Extract data from Currency Beacon API and load to PostgreSQL"""
    
    def __init__(self):
        """Initialize extractor with configuration"""
        self.api_key = os.getenv('CURRENCY_BEACON_API_KEY')
        self.base_currency = os.getenv('BASE_CURRENCY', 'USD')
        self.start_date = os.getenv('START_DATE')
        self.end_date = os.getenv('END_DATE')
        self.symbols = os.getenv('SYMBOLS', 'USD,EUR,GBP,JPY,AUD,CAD,CHF,CNY,INR,NZD')
        
        # PostgreSQL connection parameters
        self.db_host = os.getenv('POSTGRES_HOST', 'localhost')
        self.db_port = os.getenv('POSTGRES_PORT', '5432')
        self.db_name = os.getenv('POSTGRES_DB', 'forex_db')
        self.db_user = os.getenv('POSTGRES_USER')
        self.db_password = os.getenv('POSTGRES_PASSWORD')
        self.db_schema = os.getenv('POSTGRES_SCHEMA', 'raw')
        
        # API base URL
        self.base_url = 'https://api.currencybeacon.com/v1'
        
        # Validate required configuration
        self._validate_config()
        
    def _validate_config(self):
        """Validate required configuration parameters"""
        if not self.api_key:
            raise ValueError("CURRENCY_BEACON_API_KEY is required")
        if not self.db_user:
            raise ValueError("POSTGRES_USER is required")
        if not self.db_password:
            raise ValueError("POSTGRES_PASSWORD is required")
        if not self.start_date or not self.end_date:
            raise ValueError("START_DATE and END_DATE are required")
            
    def _get_db_connection(self):
        """Create and return a PostgreSQL database connection"""
        try:
            conn = psycopg2.connect(
                host=self.db_host,
                port=self.db_port,
                database=self.db_name,
                user=self.db_user,
                password=self.db_password
            )
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise
            
    def _make_api_request(self, endpoint: str, params: Dict[str, str]) -> Dict:
        """Make API request to Currency Beacon"""
        url = f"{self.base_url}/{endpoint}"
        params['api_key'] = self.api_key
        
        try:
            logger.info(f"Making API request to {endpoint}")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed for {endpoint}: {e}")
            raise
            
    def extract_rates(self) -> Dict:
        """Extract latest rates"""
        params = {
            'base': self.base_currency,
            'symbols': self.symbols
        }
        return self._make_api_request('latest', params)
        
    def extract_currencies(self) -> Dict:
        """Extract list of currencies"""
        return self._make_api_request('currencies', {})
        
    def extract_historical_rates(self) -> Dict:
        """Extract historical rates for a specific date"""
        params = {
            'base': self.base_currency,
            'date': self.start_date,
            'symbols': self.symbols
        }
        return self._make_api_request('historical', params)
        
    def extract_timeseries(self) -> Dict:
        """Extract time series data"""
        params = {
            'base': self.base_currency,
            'start_date': self.start_date,
            'end_date': self.end_date,
            'symbols': self.symbols
        }
        return self._make_api_request('timeseries', params)
        
    def _create_tables_if_not_exist(self, conn):
        """Create raw tables if they don't exist"""
        with conn.cursor() as cur:
            # Create schema if not exists
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {self.db_schema}")
            
            # Create RATES table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.db_schema}.rates (
                    id SERIAL PRIMARY KEY,
                    meta JSONB,
                    date DATE,
                    base TEXT,
                    rates JSONB,
                    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create CURRENCIES table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.db_schema}.currencies (
                    id SERIAL PRIMARY KEY,
                    meta JSONB,
                    response JSONB,
                    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create HISTORICAL_RATES table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.db_schema}.historical_rates (
                    id SERIAL PRIMARY KEY,
                    meta JSONB,
                    date DATE,
                    base TEXT,
                    rates JSONB,
                    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Create TIMESERIES table
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.db_schema}.timeseries (
                    id SERIAL PRIMARY KEY,
                    meta JSONB,
                    response JSONB,
                    start_date DATE,
                    end_date DATE,
                    base TEXT,
                    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            conn.commit()
            logger.info("Tables created/verified successfully")
            
    def load_rates(self, data: Dict, conn):
        """Load rates data to PostgreSQL"""
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {self.db_schema}.rates (meta, date, base, rates)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    json.dumps(data.get('meta', {})),
                    data.get('date'),
                    data.get('base'),
                    json.dumps(data.get('rates', {}))
                )
            )
            conn.commit()
            logger.info(f"Loaded rates data to {self.db_schema}.rates")
            
    def load_currencies(self, data: Dict, conn):
        """Load currencies data to PostgreSQL"""
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {self.db_schema}.currencies (meta, response)
                VALUES (%s, %s)
                """,
                (
                    json.dumps(data.get('meta', {})),
                    json.dumps(data.get('response', []))
                )
            )
            conn.commit()
            logger.info(f"Loaded currencies data to {self.db_schema}.currencies")
            
    def load_historical_rates(self, data: Dict, conn):
        """Load historical rates data to PostgreSQL"""
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {self.db_schema}.historical_rates (meta, date, base, rates)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    json.dumps(data.get('meta', {})),
                    data.get('date'),
                    data.get('base'),
                    json.dumps(data.get('rates', {}))
                )
            )
            conn.commit()
            logger.info(f"Loaded historical rates data to {self.db_schema}.historical_rates")
            
    def load_timeseries(self, data: Dict, conn):
        """Load timeseries data to PostgreSQL"""
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {self.db_schema}.timeseries (meta, response, start_date, end_date, base)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    json.dumps(data.get('meta', {})),
                    json.dumps(data.get('response', {})),
                    self.start_date,
                    self.end_date,
                    self.base_currency
                )
            )
            conn.commit()
            logger.info(f"Loaded timeseries data to {self.db_schema}.timeseries")
            
    def run(self):
        """Execute the full extraction and load process"""
        logger.info("Starting Currency Beacon extraction process")
        
        try:
            # Get database connection
            conn = self._get_db_connection()
            logger.info("Connected to PostgreSQL database")
            
            # Create tables if they don't exist
            self._create_tables_if_not_exist(conn)
            
            # Extract and load rates
            logger.info("Extracting latest rates...")
            rates_data = self.extract_rates()
            self.load_rates(rates_data, conn)
            
            # Extract and load currencies
            logger.info("Extracting currencies...")
            currencies_data = self.extract_currencies()
            self.load_currencies(currencies_data, conn)
            
            # Extract and load historical rates
            logger.info("Extracting historical rates...")
            historical_data = self.extract_historical_rates()
            self.load_historical_rates(historical_data, conn)
            
            # Extract and load timeseries
            logger.info("Extracting timeseries...")
            timeseries_data = self.extract_timeseries()
            self.load_timeseries(timeseries_data, conn)
            
            conn.close()
            logger.info("Extraction process completed successfully")
            
        except Exception as e:
            logger.error(f"Extraction process failed: {e}")
            raise


def main():
    """Main entry point"""
    try:
        extractor = CurrencyBeaconExtractor()
        extractor.run()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        raise


if __name__ == "__main__":
    main()
