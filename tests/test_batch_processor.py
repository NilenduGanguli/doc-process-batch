"""
Unit tests for the Luigi Batch Processor
"""
import unittest
import json
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timedelta
import tempfile
import os

# Mock luigi before importing our modules
with patch.dict('sys.modules', {'luigi': MagicMock()}):
    from luigi_batch_processor.database import DatabaseManager, StateManager
    from luigi_batch_processor.api_client import APIClient
    from luigi_batch_processor.tasks import DataPushTask, BatchFetchTask

class TestDatabaseManager(unittest.TestCase):
    """Test cases for DatabaseManager"""
    
    def setUp(self):
        self.db_manager = DatabaseManager()
    
    @patch('luigi_batch_processor.database.create_engine')
    def test_init(self, mock_create_engine):
        """Test DatabaseManager initialization"""
        db_manager = DatabaseManager()
        self.assertIsNotNone(db_manager.engine)
        self.assertIsNotNone(db_manager.SessionLocal)
    
    @patch.object(DatabaseManager, 'get_session')
    def test_get_pending_data(self, mock_get_session):
        """Test getting pending data from database"""
        # Setup mock session
        mock_session = MagicMock()
        mock_result = MagicMock()
        mock_row = MagicMock()
        mock_row._mapping = {
            'id': 1,
            'data_payload': '{"test": "data"}',
            'created_at': datetime.now(),
            'status': 'PENDING',
            'retry_count': 0
        }
        mock_result.fetchall.return_value = [mock_row]
        mock_session.execute.return_value = mock_result
        mock_get_session.return_value.__enter__.return_value = mock_session
        
        # Test
        result = self.db_manager.get_pending_data(limit=1)
        
        # Assertions
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['id'], 1)
    
    @patch.object(DatabaseManager, 'get_session')
    def test_update_data_status(self, mock_get_session):
        """Test updating data status in database"""
        # Setup mock session
        mock_session = MagicMock()
        mock_result = MagicMock()
        mock_result.rowcount = 1
        mock_session.execute.return_value = mock_result
        mock_get_session.return_value.__enter__.return_value = mock_session
        
        # Test
        result = self.db_manager.update_data_status(1, 'PROCESSING', 'batch_123')
        
        # Assertions
        self.assertTrue(result)
        mock_session.execute.assert_called_once()

class TestStateManager(unittest.TestCase):
    """Test cases for StateManager"""
    
    @patch('luigi_batch_processor.database.redis.Redis')
    def setUp(self, mock_redis):
        self.mock_redis_client = MagicMock()
        mock_redis.return_value = self.mock_redis_client
        self.state_manager = StateManager()
    
    def test_set_batch_state(self):
        """Test setting batch state"""
        self.mock_redis_client.setex.return_value = True
        
        result = self.state_manager.set_batch_state('batch_123', 'PROCESSING')
        
        self.assertTrue(result)
        self.mock_redis_client.setex.assert_called_with('batch:batch_123:state', 86400, 'PROCESSING')
    
    def test_get_batch_state(self):
        """Test getting batch state"""
        self.mock_redis_client.get.return_value = b'PROCESSING'
        
        result = self.state_manager.get_batch_state('batch_123')
        
        self.assertEqual(result, 'PROCESSING')
        self.mock_redis_client.get.assert_called_with('batch:batch_123:state')

class TestAPIClient(unittest.TestCase):
    """Test cases for APIClient"""
    
    def setUp(self):
        self.api_client = APIClient()
    
    @patch('luigi_batch_processor.api_client.requests.Session.post')
    def test_send_batch_data_success(self, mock_post):
        """Test successful batch data submission"""
        # Setup mock response
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            'batch_id': 'batch_123',
            'estimated_delay_minutes': 15,
            'status': 'accepted'
        }
        mock_response.raise_for_status.return_value = None
        mock_post.return_value = mock_response
        
        # Test
        data_payload = {'test': 'data'}
        result = self.api_client.send_batch_data(data_payload)
        
        # Assertions
        self.assertIsNotNone(result)
        self.assertEqual(result['batch_id'], 'batch_123')
        self.assertEqual(result['estimated_delay_minutes'], 15)
    
    @patch('luigi_batch_processor.api_client.requests.Session.post')
    def test_fetch_batch_results_success(self, mock_post):
        """Test successful batch results fetch"""
        # Setup mock response
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            'batch_id': 'batch_123',
            'results': {'column1': 'value1', 'column2': 'value2'},
            'status': 'completed'
        }
        mock_response.raise_for_status.return_value = None
        mock_post.return_value = mock_response
        
        # Test
        result = self.api_client.fetch_batch_results('batch_123')
        
        # Assertions
        self.assertIsNotNone(result)
        self.assertEqual(result['batch_id'], 'batch_123')
        self.assertIn('results', result)
    
    @patch('luigi_batch_processor.api_client.requests.Session.get')
    def test_check_api_health(self, mock_get):
        """Test API health check"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_get.return_value = mock_response
        
        result = self.api_client.check_api_health()
        
        self.assertTrue(result)

class TestDataPushTask(unittest.TestCase):
    """Test cases for DataPushTask"""
    
    def setUp(self):
        # Create a temporary directory for outputs
        self.temp_dir = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__('shutil').rmtree(self.temp_dir))
    
    @patch('luigi_batch_processor.tasks.DatabaseManager')
    @patch('luigi_batch_processor.tasks.APIClient')
    @patch('luigi_batch_processor.tasks.StateManager')
    def test_data_push_task_success(self, mock_state_manager, mock_api_client, mock_db_manager):
        """Test successful data push task execution"""
        # Setup mocks
        mock_db_instance = mock_db_manager.return_value
        mock_api_instance = mock_api_client.return_value
        mock_state_instance = mock_state_manager.return_value
        
        # Mock data payload
        mock_db_instance._get_data_payload = MagicMock(return_value={
            'data_id': 1,
            'payload': {'test': 'data'},
            'metadata': {}
        })
        
        # Mock API response
        mock_api_instance.send_batch_data.return_value = {
            'batch_id': 'batch_123',
            'estimated_delay_minutes': 15
        }
        
        # Mock database updates
        mock_db_instance.update_data_status.return_value = True
        mock_state_instance.set_batch_state.return_value = True
        mock_state_instance.set_batch_schedule_info.return_value = True
        
        # Create task with mocked luigi.Task
        with patch('luigi_batch_processor.tasks.luigi.Task.__init__'):
            with patch('luigi_batch_processor.tasks.luigi.LocalTarget') as mock_target:
                # Setup mock output file
                mock_file = MagicMock()
                mock_target.return_value.open.return_value.__enter__.return_value = mock_file
                
                # Create and run task
                task = DataPushTask(data_id=1, dynamic_scheduling=True)
                task.db_manager = mock_db_instance
                task.api_client = mock_api_instance
                task.state_manager = mock_state_instance
                
                # Mock the _get_data_payload method
                task._get_data_payload = MagicMock(return_value={
                    'data_id': 1,
                    'payload': {'test': 'data'},
                    'metadata': {}
                })
                
                # Run the task
                task.run()
                
                # Verify database status updates
                mock_db_instance.update_data_status.assert_any_call(1, 'PROCESSING')
                mock_db_instance.update_data_status.assert_any_call(1, 'WAITING_RESULTS', 'batch_123')
                
                # Verify API call
                mock_api_instance.send_batch_data.assert_called_once()
                
                # Verify state management
                mock_state_instance.set_batch_state.assert_called_with('batch_123', 'SUBMITTED')

class TestBatchFetchTask(unittest.TestCase):
    """Test cases for BatchFetchTask"""
    
    @patch('luigi_batch_processor.tasks.DatabaseManager')
    @patch('luigi_batch_processor.tasks.APIClient')  
    @patch('luigi_batch_processor.tasks.StateManager')
    def test_batch_fetch_task_success(self, mock_state_manager, mock_api_client, mock_db_manager):
        """Test successful batch fetch task execution"""
        # Setup mocks
        mock_db_instance = mock_db_manager.return_value
        mock_api_instance = mock_api_client.return_value
        mock_state_instance = mock_state_manager.return_value
        
        # Mock API response
        mock_api_instance.fetch_batch_results.return_value = {
            'batch_id': 'batch_123',
            'column1': 'value1',
            'column2': 'value2'
        }
        
        # Mock database update
        mock_db_instance.update_batch_results.return_value = True
        mock_state_instance.set_batch_state.return_value = True
        
        # Create task with past scheduled time
        past_time = (datetime.now() - timedelta(minutes=1)).isoformat()
        
        with patch('luigi_batch_processor.tasks.luigi.Task.__init__'):
            with patch('luigi_batch_processor.tasks.luigi.LocalTarget') as mock_target:
                # Setup mock output file
                mock_file = MagicMock()
                mock_target.return_value.open.return_value.__enter__.return_value = mock_file
                
                # Create and run task
                task = BatchFetchTask(batch_id='batch_123', scheduled_time=past_time)
                task.db_manager = mock_db_instance
                task.api_client = mock_api_instance
                task.state_manager = mock_state_instance
                
                # Run the task
                task.run()
                
                # Verify API call
                mock_api_instance.fetch_batch_results.assert_called_once_with('batch_123')
                
                # Verify database update
                mock_db_instance.update_batch_results.assert_called_once()
                
                # Verify state update
                mock_state_instance.set_batch_state.assert_called_with('batch_123', 'COMPLETED')

if __name__ == '__main__':
    # Create outputs directory for tests
    os.makedirs('outputs', exist_ok=True)
    
    # Run tests
    unittest.main(verbosity=2)