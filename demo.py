#!/usr/bin/env python3
"""
Demo script to showcase the Luigi Batch Processor functionality
"""
import json
import time
import logging
from datetime import datetime
from luigi_batch_processor.database import DatabaseManager, StateManager
from luigi_batch_processor.api_client import APIClient
from luigi_batch_processor.monitoring import HealthMonitor, PerformanceMonitor

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def demo_database_operations():
    """Demonstrate database operations"""
    print("\n" + "="*60)
    print("DEMO: Database Operations")
    print("="*60)
    
    db_manager = DatabaseManager()
    
    # Get pending data
    print("\n1. Fetching pending data...")
    pending_data = db_manager.get_pending_data(limit=3)
    print(f"Found {len(pending_data)} pending records:")
    for data in pending_data:
        print(f"  - ID: {data['id']}, Status: {data['status']}")
    
    if pending_data:
        # Update a record status
        first_id = pending_data[0]['id']
        print(f"\n2. Updating status for record {first_id}...")
        success = db_manager.update_data_status(first_id, 'PROCESSING', 'demo_batch_123')
        print(f"Update successful: {success}")
    
    # Get waiting batches
    print("\n3. Checking for waiting batches...")
    waiting = db_manager.get_waiting_batches()
    print(f"Found {len(waiting)} waiting batches")

def demo_state_management():
    """Demonstrate Redis state management"""
    print("\n" + "="*60)
    print("DEMO: State Management (Redis)")
    print("="*60)
    
    state_manager = StateManager()
    
    # Set and get batch state
    batch_id = f"demo_batch_{int(time.time())}"
    print(f"\n1. Setting state for batch {batch_id}...")
    
    success = state_manager.set_batch_state(batch_id, 'SUBMITTED')
    print(f"State set successful: {success}")
    
    state = state_manager.get_batch_state(batch_id)
    print(f"Retrieved state: {state}")
    
    # Set scheduling info
    print(f"\n2. Setting schedule info for batch {batch_id}...")
    schedule_time = datetime.now().isoformat()
    success = state_manager.set_batch_schedule_info(batch_id, schedule_time)
    print(f"Schedule info set: {success}")
    
    retrieved_schedule = state_manager.get_batch_schedule_info(batch_id)
    print(f"Retrieved schedule: {retrieved_schedule}")

def demo_api_client():
    """Demonstrate API client functionality (mock mode)"""
    print("\n" + "="*60)
    print("DEMO: API Client Operations")
    print("="*60)
    
    api_client = APIClient()
    
    # Check API health
    print("\n1. Checking API health...")
    try:
        health = api_client.check_api_health()
        print(f"API Health: {'OK' if health else 'FAILED'}")
    except Exception as e:
        print(f"API Health Check Error: {str(e)}")
    
    # Simulate batch data submission
    print("\n2. Simulating batch data submission...")
    sample_payload = {
        'data_id': 999,
        'payload': {
            'customer_id': 1234,
            'order_amount': 199.99,
            'product_category': 'electronics'
        },
        'metadata': {
            'source': 'demo',
            'priority': 'high'
        }
    }
    
    try:
        print("Payload to send:")
        print(json.dumps(sample_payload, indent=2))
        
        # Note: This will likely fail in demo mode without actual API
        response = api_client.send_batch_data(sample_payload)
        print("API Response:")
        print(json.dumps(response, indent=2))
    except Exception as e:
        print(f"API call failed (expected in demo): {str(e)}")

def demo_monitoring():
    """Demonstrate monitoring capabilities"""
    print("\n" + "="*60)
    print("DEMO: Health Monitoring")
    print("="*60)
    
    health_monitor = HealthMonitor()
    
    # Generate health report
    print("\n1. Generating comprehensive health report...")
    health_report = health_monitor.generate_health_report()
    
    print("Health Report:")
    print(json.dumps({
        'timestamp': health_report['timestamp'],
        'overall_status': health_report['overall_status'],
        'components': {k: v['status'] for k, v in health_report['components'].items()},
        'issues_count': len(health_report.get('issues', []))
    }, indent=2))
    
    # Check for stuck batches
    print("\n2. Checking for stuck batches...")
    stuck_batches = health_monitor.get_stuck_batches(hours_threshold=1)
    print(f"Found {len(stuck_batches)} potentially stuck batches")
    
    # Performance metrics
    print("\n3. Getting performance metrics...")
    perf_monitor = PerformanceMonitor()
    try:
        metrics = perf_monitor.get_throughput_metrics(hours=24)
        print(f"24h Processing Stats:")
        if 'error' not in metrics:
            print(f"  Total Processed: {metrics.get('total_processed', 0)}")
            print(f"  Avg Hourly Rate: {metrics.get('avg_hourly_throughput', 0)}")
        else:
            print(f"  Error: {metrics['error']}")
    except Exception as e:
        print(f"  Performance metrics error: {str(e)}")

def demo_workflow_components():
    """Demonstrate workflow components"""
    print("\n" + "="*60)
    print("DEMO: Workflow Components")
    print("="*60)
    
    print("\n1. Data Push Workflow Components:")
    print("   - DataPushTask: Reads Oracle data, calls API, updates status")
    print("   - Dynamic scheduling based on API estimated delay")
    print("   - External state management via Redis")
    print("   - Error handling and retry logic")
    
    print("\n2. Batch Fetch Workflow Components:")
    print("   - BatchFetchTask: Retrieves results from API")
    print("   - Updates Oracle table with response data")
    print("   - Handles 'not ready' responses with intelligent retry")
    print("   - PeriodicBatchFetchTask: Fixed interval alternative")
    
    print("\n3. Workflow Orchestration:")
    print("   - BatchProcessorWorkflow: Main data push coordinator")
    print("   - BatchFetchWorkflow: Result retrieval coordinator")
    print("   - Independent execution of push and fetch flows")
    
    print("\n4. Production Features:")
    print("   - Connection pooling for Oracle database")
    print("   - Configurable retry mechanisms")
    print("   - Comprehensive logging and monitoring")
    print("   - Health checks and performance metrics")
    print("   - Docker containerization support")
    print("   - Kubernetes deployment configurations")

def main():
    """Run the complete demo"""
    print("Luigi Batch Processor - Production Demo")
    print("=" * 80)
    print(f"Demo started at: {datetime.now()}")
    
    try:
        # Run all demos
        demo_database_operations()
        demo_state_management()
        demo_api_client()
        demo_monitoring()
        demo_workflow_components()
        
        print("\n" + "="*80)
        print("DEMO SUMMARY")
        print("="*80)
        print("✅ Database operations demonstrated")
        print("✅ Redis state management demonstrated") 
        print("✅ API client functionality demonstrated")
        print("✅ Health monitoring demonstrated")
        print("✅ Workflow components explained")
        
        print("\n" + "="*80)
        print("NEXT STEPS")
        print("="*80)
        print("1. Configure your .env file with actual database/API credentials")
        print("2. Set up Oracle database with the provided schema (sql/init.sql)")
        print("3. Start Redis server for state management")
        print("4. Run: './run.sh start-scheduler' to start Luigi scheduler")
        print("5. Execute: './run.sh run-processor 10 dynamic' to process data")
        print("6. Monitor: './run.sh status' to check system health")
        print("7. Deploy to production using Docker Compose or Kubernetes")
        
    except Exception as e:
        logger.error(f"Demo failed: {str(e)}")
        print(f"\n❌ Demo encountered an error: {str(e)}")
        print("This is expected if dependencies are not fully configured.")
    
    print(f"\nDemo completed at: {datetime.now()}")

if __name__ == "__main__":
    main()