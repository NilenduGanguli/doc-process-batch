"""
Database connection and operations module
"""
import logging
import cx_Oracle
import redis
from typing import List, Dict, Any, Optional
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from contextlib import contextmanager
from luigi_batch_processor.config import DatabaseConfig, RedisConfig

logger = logging.getLogger(__name__)

class DatabaseManager:
    """Manages Oracle database connections and operations"""
    
    def __init__(self):
        self.engine = create_engine(
            DatabaseConfig.get_oracle_connection_string(),
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            pool_recycle=3600
        )
        self.SessionLocal = sessionmaker(bind=self.engine)
    
    @contextmanager
    def get_session(self):
        """Get database session with automatic cleanup"""
        session = self.SessionLocal()
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error(f"Database session error: {str(e)}")
            raise
        finally:
            session.close()
    
    def get_pending_data(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Fetch pending data from Oracle table"""
        query = text("""
            SELECT 
                id,
                data_payload,
                created_at,
                status,
                retry_count
            FROM batch_data_table 
            WHERE status = 'PENDING' 
            AND retry_count < 3
            ORDER BY created_at ASC
            FETCH FIRST :limit ROWS ONLY
        """)
        
        with self.get_session() as session:
            result = session.execute(query, {'limit': limit})
            return [dict(row._mapping) for row in result.fetchall()]
    
    def update_data_status(self, data_id: int, status: str, batch_id: Optional[str] = None) -> bool:
        """Update data status in the database"""
        try:
            if batch_id:
                query = text("""
                    UPDATE batch_data_table 
                    SET status = :status, batch_id = :batch_id, updated_at = SYSTIMESTAMP 
                    WHERE id = :data_id
                """)
                params = {'status': status, 'batch_id': batch_id, 'data_id': data_id}
            else:
                query = text("""
                    UPDATE batch_data_table 
                    SET status = :status, updated_at = SYSTIMESTAMP 
                    WHERE id = :data_id
                """)
                params = {'status': status, 'data_id': data_id}
            
            with self.get_session() as session:
                result = session.execute(query, params)
                return result.rowcount > 0
        except Exception as e:
            logger.error(f"Failed to update data status: {str(e)}")
            return False
    
    def increment_retry_count(self, data_id: int) -> bool:
        """Increment retry count for failed data"""
        try:
            query = text("""
                UPDATE batch_data_table 
                SET retry_count = retry_count + 1, updated_at = SYSTIMESTAMP 
                WHERE id = :data_id
            """)
            
            with self.get_session() as session:
                result = session.execute(query, {'data_id': data_id})
                return result.rowcount > 0
        except Exception as e:
            logger.error(f"Failed to increment retry count: {str(e)}")
            return False
    
    def get_waiting_batches(self) -> List[Dict[str, Any]]:
        """Get batches that are waiting for results"""
        query = text("""
            SELECT DISTINCT 
                batch_id,
                MIN(created_at) as batch_created_at,
                COUNT(*) as record_count
            FROM batch_data_table 
            WHERE status = 'WAITING_RESULTS'
            GROUP BY batch_id
            ORDER BY MIN(created_at) ASC
        """)
        
        with self.get_session() as session:
            result = session.execute(query)
            return [dict(row._mapping) for row in result.fetchall()]
    
    def update_batch_results(self, batch_id: str, results: Dict[str, Any]) -> bool:
        """Update batch results in the database"""
        try:
            # Build dynamic update query based on results keys
            set_clauses = []
            params = {'batch_id': batch_id}
            
            for key, value in results.items():
                if key != 'batch_id':  # Exclude batch_id from update fields
                    set_clauses.append(f"{key} = :{key}")
                    params[key] = value
            
            if not set_clauses:
                logger.warning(f"No valid fields to update for batch {batch_id}")
                return False
            
            set_clause = ', '.join(set_clauses)
            query = text(f"""
                UPDATE batch_data_table 
                SET {set_clause}, status = 'COMPLETED', updated_at = SYSTIMESTAMP 
                WHERE batch_id = :batch_id AND status = 'WAITING_RESULTS'
            """)
            
            with self.get_session() as session:
                result = session.execute(query, params)
                logger.info(f"Updated {result.rowcount} records for batch {batch_id}")
                return result.rowcount > 0
        except Exception as e:
            logger.error(f"Failed to update batch results: {str(e)}")
            return False

class StateManager:
    """Manages external state using Redis"""
    
    def __init__(self):
        self.redis_client = redis.Redis(**RedisConfig.get_connection_params())
    
    def set_batch_state(self, batch_id: str, state: str, ttl: int = 86400) -> bool:
        """Set batch state with TTL"""
        try:
            return self.redis_client.setex(f"batch:{batch_id}:state", ttl, state)
        except Exception as e:
            logger.error(f"Failed to set batch state: {str(e)}")
            return False
    
    def get_batch_state(self, batch_id: str) -> Optional[str]:
        """Get batch state"""
        try:
            state = self.redis_client.get(f"batch:{batch_id}:state")
            return state.decode() if state else None
        except Exception as e:
            logger.error(f"Failed to get batch state: {str(e)}")
            return None
    
    def set_batch_schedule_info(self, batch_id: str, scheduled_time: str, ttl: int = 86400) -> bool:
        """Set batch scheduling information"""
        try:
            return self.redis_client.setex(f"batch:{batch_id}:schedule", ttl, scheduled_time)
        except Exception as e:
            logger.error(f"Failed to set batch schedule info: {str(e)}")
            return False
    
    def get_batch_schedule_info(self, batch_id: str) -> Optional[str]:
        """Get batch scheduling information"""
        try:
            info = self.redis_client.get(f"batch:{batch_id}:schedule")
            return info.decode() if info else None
        except Exception as e:
            logger.error(f"Failed to get batch schedule info: {str(e)}")
            return None
    
    def increment_task_counter(self, key: str) -> int:
        """Increment and return task counter"""
        try:
            return self.redis_client.incr(key)
        except Exception as e:
            logger.error(f"Failed to increment counter: {str(e)}")
            return 0
    
    def set_with_ttl(self, key: str, value: str, ttl: int = 3600) -> bool:
        """Set key-value pair with TTL"""
        try:
            return self.redis_client.setex(key, ttl, value)
        except Exception as e:
            logger.error(f"Failed to set key with TTL: {str(e)}")
            return False
    
    def get_value(self, key: str) -> Optional[str]:
        """Get value by key"""
        try:
            value = self.redis_client.get(key)
            return value.decode() if value else None
        except Exception as e:
            logger.error(f"Failed to get value: {str(e)}")
            return None