"""
Core Luigi tasks for batch processing workflow
"""
import json
import logging
import luigi
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
from luigi_batch_processor.database import DatabaseManager, StateManager
from luigi_batch_processor.api_client import APIClient
from luigi_batch_processor.config import BatchProcessingConfig

logger = logging.getLogger(__name__)

class DataPushTask(luigi.Task):
    """
    Task to read data from Oracle and send to external API
    """
    data_id = luigi.IntParameter()
    dynamic_scheduling = luigi.BoolParameter(default=True)
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.db_manager = DatabaseManager()
        self.api_client = APIClient()
        self.state_manager = StateManager()
    
    def output(self):
        return luigi.LocalTarget(f"outputs/data_push_{self.data_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
    
    def run(self):
        """Execute data push workflow"""
        try:
            # Update status to PROCESSING
            self.db_manager.update_data_status(self.data_id, 'PROCESSING')
            
            # Get data from database
            data = self._get_data_payload()
            if not data:
                raise ValueError(f"No data found for ID {self.data_id}")
            
            # Send data to API
            api_response = self.api_client.send_batch_data(data)
            if not api_response:
                raise ValueError("API response is empty")
            
            batch_id = api_response.get('batch_id')
            estimated_delay = api_response.get('estimated_delay_minutes', 
                                            BatchProcessingConfig.DEFAULT_FETCH_INTERVAL_MINUTES)
            
            # Update database with batch ID and status
            self.db_manager.update_data_status(self.data_id, 'WAITING_RESULTS', batch_id)
            
            # Set external state
            self.state_manager.set_batch_state(batch_id, 'SUBMITTED')
            
            # Schedule fetch task based on dynamic_scheduling flag
            if self.dynamic_scheduling:
                fetch_time = datetime.now() + timedelta(minutes=estimated_delay)
                self.state_manager.set_batch_schedule_info(batch_id, fetch_time.isoformat())
                
                # Yield dynamic fetch task
                yield BatchFetchTask(
                    batch_id=batch_id,
                    scheduled_time=fetch_time.isoformat()
                )
            else:
                # Schedule periodic fetch task
                yield PeriodicBatchFetchTask(batch_id=batch_id)
            
            # Save task output
            result = {
                'data_id': self.data_id,
                'batch_id': batch_id,
                'estimated_delay': estimated_delay,
                'status': 'SUCCESS',
                'timestamp': datetime.now().isoformat()
            }
            
            with self.output().open('w') as f:
                json.dump(result, f, indent=2)
            
            logger.info(f"Successfully processed data ID {self.data_id}, batch ID {batch_id}")
            
        except Exception as e:
            logger.error(f"Failed to process data ID {self.data_id}: {str(e)}")
            self.db_manager.increment_retry_count(self.data_id)
            self.db_manager.update_data_status(self.data_id, 'FAILED')
            raise
    
    def _get_data_payload(self) -> Optional[Dict[str, Any]]:
        """Get data payload for the given data_id"""
        with self.db_manager.get_session() as session:
            from sqlalchemy import text
            query = text("""
                SELECT data_payload, metadata 
                FROM batch_data_table 
                WHERE id = :data_id
            """)
            result = session.execute(query, {'data_id': self.data_id})
            row = result.fetchone()
            
            if row:
                return {
                    'data_id': self.data_id,
                    'payload': json.loads(row.data_payload) if row.data_payload else {},
                    'metadata': json.loads(row.metadata) if row.metadata else {}
                }
            return None

class BatchFetchTask(luigi.Task):
    """
    Task to fetch batch results from external API (dynamically scheduled)
    """
    batch_id = luigi.Parameter()
    scheduled_time = luigi.Parameter()
    max_retries = luigi.IntParameter(default=5)
    retry_count = luigi.IntParameter(default=0)
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.db_manager = DatabaseManager()
        self.api_client = APIClient()
        self.state_manager = StateManager()
    
    def output(self):
        return luigi.LocalTarget(f"outputs/batch_fetch_{self.batch_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
    
    def run(self):
        """Execute batch fetch workflow"""
        try:
            # Check if it's time to fetch
            scheduled_datetime = datetime.fromisoformat(self.scheduled_time)
            if datetime.now() < scheduled_datetime:
                logger.info(f"Batch {self.batch_id} not ready yet, scheduled for {self.scheduled_time}")
                # Reschedule for later
                yield BatchFetchTask(
                    batch_id=self.batch_id,
                    scheduled_time=self.scheduled_time,
                    retry_count=self.retry_count
                )
                return
            
            # Fetch results from API
            results = self.api_client.fetch_batch_results(self.batch_id)
            
            if results is None:
                # Results not ready, schedule retry if under max retries
                if self.retry_count < self.max_retries:
                    next_fetch_time = datetime.now() + timedelta(
                        minutes=BatchProcessingConfig.DEFAULT_FETCH_INTERVAL_MINUTES
                    )
                    logger.info(f"Batch {self.batch_id} not ready, retrying at {next_fetch_time}")
                    
                    yield BatchFetchTask(
                        batch_id=self.batch_id,
                        scheduled_time=next_fetch_time.isoformat(),
                        retry_count=self.retry_count + 1
                    )
                    return
                else:
                    raise ValueError(f"Max retries exceeded for batch {self.batch_id}")
            
            # Update database with results
            success = self.db_manager.update_batch_results(self.batch_id, results)
            if not success:
                raise ValueError(f"Failed to update database for batch {self.batch_id}")
            
            # Update external state
            self.state_manager.set_batch_state(self.batch_id, 'COMPLETED')
            
            # Save task output
            result = {
                'batch_id': self.batch_id,
                'results': results,
                'status': 'SUCCESS',
                'timestamp': datetime.now().isoformat(),
                'retry_count': self.retry_count
            }
            
            with self.output().open('w') as f:
                json.dump(result, f, indent=2)
            
            logger.info(f"Successfully fetched and updated results for batch {self.batch_id}")
            
        except Exception as e:
            logger.error(f"Failed to fetch results for batch {self.batch_id}: {str(e)}")
            self.state_manager.set_batch_state(self.batch_id, 'FAILED')
            raise

class PeriodicBatchFetchTask(luigi.Task):
    """
    Task to fetch batch results with periodic intervals (non-dynamic scheduling)
    """
    batch_id = luigi.Parameter()
    attempt = luigi.IntParameter(default=1)
    max_attempts = luigi.IntParameter(default=144)  # 24 hours with 10-minute intervals
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.db_manager = DatabaseManager()
        self.api_client = APIClient()
        self.state_manager = StateManager()
    
    def output(self):
        return luigi.LocalTarget(f"outputs/periodic_fetch_{self.batch_id}_{self.attempt}.json")
    
    def run(self):
        """Execute periodic batch fetch"""
        try:
            # Fetch results from API
            results = self.api_client.fetch_batch_results(self.batch_id)
            
            if results is None:
                # Results not ready, schedule next attempt if under max attempts
                if self.attempt < self.max_attempts:
                    logger.info(f"Batch {self.batch_id} not ready, attempt {self.attempt}/{self.max_attempts}")
                    
                    # Schedule next attempt
                    yield PeriodicBatchFetchTask(
                        batch_id=self.batch_id,
                        attempt=self.attempt + 1
                    )
                    return
                else:
                    raise ValueError(f"Max attempts exceeded for batch {self.batch_id}")
            
            # Update database with results
            success = self.db_manager.update_batch_results(self.batch_id, results)
            if not success:
                raise ValueError(f"Failed to update database for batch {self.batch_id}")
            
            # Update external state
            self.state_manager.set_batch_state(self.batch_id, 'COMPLETED')
            
            # Save task output
            result = {
                'batch_id': self.batch_id,
                'results': results,
                'status': 'SUCCESS',
                'timestamp': datetime.now().isoformat(),
                'attempt': self.attempt
            }
            
            with self.output().open('w') as f:
                json.dump(result, f, indent=2)
            
            logger.info(f"Successfully completed periodic fetch for batch {self.batch_id}")
            
        except Exception as e:
            logger.error(f"Periodic fetch failed for batch {self.batch_id}: {str(e)}")
            self.state_manager.set_batch_state(self.batch_id, 'FAILED')
            raise

class BatchProcessorWorkflow(luigi.WrapperTask):
    """
    Main workflow task to coordinate the entire batch processing pipeline
    """
    batch_size = luigi.IntParameter(default=10)
    dynamic_scheduling = luigi.BoolParameter(default=True)
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.db_manager = DatabaseManager()
    
    def requires(self):
        """Get pending data and create data push tasks"""
        pending_data = self.db_manager.get_pending_data(limit=self.batch_size)
        
        logger.info(f"Found {len(pending_data)} pending data records")
        
        for data_record in pending_data:
            yield DataPushTask(
                data_id=data_record['id'],
                dynamic_scheduling=self.dynamic_scheduling
            )

class BatchFetchWorkflow(luigi.WrapperTask):
    """
    Separate workflow for fetching results from batches in 'WAITING_RESULTS' status
    """
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.db_manager = DatabaseManager()
    
    def requires(self):
        """Get waiting batches and create fetch tasks"""
        waiting_batches = self.db_manager.get_waiting_batches()
        
        logger.info(f"Found {len(waiting_batches)} waiting batches")
        
        for batch in waiting_batches:
            batch_id = batch['batch_id']
            
            # Create fetch task for each waiting batch
            yield BatchFetchTask(
                batch_id=batch_id,
                scheduled_time=datetime.now().isoformat()  # Fetch immediately
            )