"""
Configuration module for the Luigi Batch Processor
"""
import os
import logging
from typing import Dict, Any
from decouple import Config, RepositoryEnv

# Load environment variables
config = Config(RepositoryEnv('.env'))

class DatabaseConfig:
    """Database configuration"""
    ORACLE_HOST = config('ORACLE_HOST', default='localhost')
    ORACLE_PORT = config('ORACLE_PORT', default=1521, cast=int)
    ORACLE_SERVICE = config('ORACLE_SERVICE', default='XEPDB1')
    ORACLE_USERNAME = config('ORACLE_USERNAME', default='batch_user')
    ORACLE_PASSWORD = config('ORACLE_PASSWORD', default='batch_password')
    
    @classmethod
    def get_oracle_connection_string(cls) -> str:
        return f"oracle+cx_oracle://{cls.ORACLE_USERNAME}:{cls.ORACLE_PASSWORD}@{cls.ORACLE_HOST}:{cls.ORACLE_PORT}/{cls.ORACLE_SERVICE}"

class APIConfig:
    """API configuration"""
    BASE_URL = config('API_BASE_URL', default='https://test.io')
    TIMEOUT = config('API_TIMEOUT', default=30, cast=int)
    RETRY_ATTEMPTS = config('API_RETRY_ATTEMPTS', default=3, cast=int)
    
    @classmethod
    def get_headers(cls) -> Dict[str, str]:
        return {
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'User-Agent': 'Luigi-Batch-Processor/1.0'
        }

class LuigiConfig:
    """Luigi configuration"""
    SCHEDULER_HOST = config('LUIGI_SCHEDULER_HOST', default='localhost')
    SCHEDULER_PORT = config('LUIGI_SCHEDULER_PORT', default=8082, cast=int)
    WORKER_PROCESSES = config('LUIGI_WORKER_PROCESSES', default=4, cast=int)

class RedisConfig:
    """Redis configuration for external state management"""
    HOST = config('REDIS_HOST', default='localhost')
    PORT = config('REDIS_PORT', default=6379, cast=int)
    DB = config('REDIS_DB', default=0, cast=int)
    PASSWORD = config('REDIS_PASSWORD', default=None)
    
    @classmethod
    def get_connection_params(cls) -> Dict[str, Any]:
        params = {
            'host': cls.HOST,
            'port': cls.PORT,
            'db': cls.DB,
            'decode_responses': True
        }
        if cls.PASSWORD:
            params['password'] = cls.PASSWORD
        return params

class BatchProcessingConfig:
    """Batch processing configuration"""
    DEFAULT_FETCH_INTERVAL_MINUTES = config('DEFAULT_FETCH_INTERVAL_MINUTES', default=10, cast=int)
    MAX_CONCURRENT_BATCHES = config('MAX_CONCURRENT_BATCHES', default=5, cast=int)
    BATCH_TIMEOUT_HOURS = config('BATCH_TIMEOUT_HOURS', default=24, cast=int)

class LoggingConfig:
    """Logging configuration"""
    LEVEL = config('LOG_LEVEL', default='INFO')
    FILE_PATH = config('LOG_FILE_PATH', default='logs/luigi_batch_processor.log')
    
    @classmethod
    def setup_logging(cls):
        """Setup logging configuration"""
        # Ensure logs directory exists
        os.makedirs(os.path.dirname(cls.FILE_PATH), exist_ok=True)
        
        # Configure logging
        logging.basicConfig(
            level=getattr(logging, cls.LEVEL),
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(cls.FILE_PATH),
                logging.StreamHandler()
            ]
        )