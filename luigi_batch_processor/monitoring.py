"""
Monitoring and health check utilities for Luigi Batch Processor
"""
import logging
import json
from datetime import datetime, timedelta
from typing import Dict, Any, List
from luigi_batch_processor.database import DatabaseManager, StateManager
from luigi_batch_processor.api_client import APIClient

logger = logging.getLogger(__name__)

class HealthMonitor:
    """Health monitoring for the batch processing system"""
    
    def __init__(self):
        self.db_manager = DatabaseManager()
        self.state_manager = StateManager()
        self.api_client = APIClient()
    
    def check_database_health(self) -> Dict[str, Any]:
        """Check database connectivity and basic operations"""
        try:
            with self.db_manager.get_session() as session:
                # Simple connectivity test
                from sqlalchemy import text
                result = session.execute(text("SELECT 1 FROM DUAL"))
                row = result.fetchone()
                
                if row and row[0] == 1:
                    return {
                        'status': 'healthy',
                        'message': 'Database connection successful',
                        'timestamp': datetime.now().isoformat()
                    }
                else:
                    return {
                        'status': 'unhealthy',
                        'message': 'Database query returned unexpected result',
                        'timestamp': datetime.now().isoformat()
                    }
        except Exception as e:
            return {
                'status': 'unhealthy',
                'message': f'Database connection failed: {str(e)}',
                'timestamp': datetime.now().isoformat()
            }
    
    def check_redis_health(self) -> Dict[str, Any]:
        """Check Redis connectivity and operations"""
        try:
            # Test basic Redis operations
            test_key = f"health_check_{datetime.now().timestamp()}"
            test_value = "health_check_value"
            
            # Set and get test value
            self.state_manager.set_with_ttl(test_key, test_value, 60)
            retrieved_value = self.state_manager.get_value(test_key)
            
            if retrieved_value == test_value:
                return {
                    'status': 'healthy',
                    'message': 'Redis connection and operations successful',
                    'timestamp': datetime.now().isoformat()
                }
            else:
                return {
                    'status': 'unhealthy',
                    'message': 'Redis operation failed - value mismatch',
                    'timestamp': datetime.now().isoformat()
                }
        except Exception as e:
            return {
                'status': 'unhealthy',
                'message': f'Redis connection failed: {str(e)}',
                'timestamp': datetime.now().isoformat()
            }
    
    def check_api_health(self) -> Dict[str, Any]:
        """Check external API health"""
        try:
            if self.api_client.check_api_health():
                return {
                    'status': 'healthy',
                    'message': 'External API is responding',
                    'timestamp': datetime.now().isoformat()
                }
            else:
                return {
                    'status': 'unhealthy',
                    'message': 'External API is not responding',
                    'timestamp': datetime.now().isoformat()
                }
        except Exception as e:
            return {
                'status': 'unhealthy',
                'message': f'API health check failed: {str(e)}',
                'timestamp': datetime.now().isoformat()
            }
    
    def get_processing_statistics(self) -> Dict[str, Any]:
        """Get current processing statistics"""
        try:
            with self.db_manager.get_session() as session:
                from sqlalchemy import text
                
                # Get status counts
                status_query = text("""
                    SELECT status, COUNT(*) as count 
                    FROM batch_data_table 
                    GROUP BY status
                """)
                
                status_result = session.execute(status_query)
                status_counts = {row.status: row.count for row in status_result.fetchall()}
                
                # Get processing rates (last 24 hours)
                rate_query = text("""
                    SELECT 
                        COUNT(*) as total_processed,
                        SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) as completed,
                        SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed
                    FROM batch_data_table 
                    WHERE updated_at >= SYSTIMESTAMP - INTERVAL '24' HOUR
                """)
                
                rate_result = session.execute(rate_query)
                rate_row = rate_result.fetchone()
                
                # Calculate success rate
                total_processed = rate_row.total_processed if rate_row.total_processed else 0
                completed = rate_row.completed if rate_row.completed else 0
                failed = rate_row.failed if rate_row.failed else 0
                
                success_rate = (completed / total_processed * 100) if total_processed > 0 else 0
                
                return {
                    'status_counts': status_counts,
                    'last_24h_stats': {
                        'total_processed': total_processed,
                        'completed': completed,
                        'failed': failed,
                        'success_rate_percent': round(success_rate, 2)
                    },
                    'timestamp': datetime.now().isoformat()
                }
        except Exception as e:
            logger.error(f"Failed to get processing statistics: {str(e)}")
            return {
                'error': f'Failed to get statistics: {str(e)}',
                'timestamp': datetime.now().isoformat()
            }
    
    def get_stuck_batches(self, hours_threshold: int = 2) -> List[Dict[str, Any]]:
        """Identify batches that might be stuck in processing"""
        try:
            with self.db_manager.get_session() as session:
                from sqlalchemy import text
                
                query = text("""
                    SELECT 
                        id, 
                        batch_id, 
                        status, 
                        created_at, 
                        updated_at,
                        retry_count
                    FROM batch_data_table 
                    WHERE status IN ('PROCESSING', 'WAITING_RESULTS')
                    AND updated_at < SYSTIMESTAMP - INTERVAL :hours_threshold HOUR
                    ORDER BY updated_at ASC
                """)
                
                result = session.execute(query, {'hours_threshold': hours_threshold})
                
                stuck_batches = []
                for row in result.fetchall():
                    stuck_batches.append({
                        'id': row.id,
                        'batch_id': row.batch_id,
                        'status': row.status,
                        'created_at': row.created_at.isoformat() if row.created_at else None,
                        'updated_at': row.updated_at.isoformat() if row.updated_at else None,
                        'retry_count': row.retry_count,
                        'stuck_duration_hours': hours_threshold
                    })
                
                return stuck_batches
                
        except Exception as e:
            logger.error(f"Failed to get stuck batches: {str(e)}")
            return []
    
    def generate_health_report(self) -> Dict[str, Any]:
        """Generate comprehensive health report"""
        report = {
            'timestamp': datetime.now().isoformat(),
            'overall_status': 'healthy',  # Will be updated based on checks
            'components': {},
            'statistics': {},
            'issues': []
        }
        
        # Check all components
        db_health = self.check_database_health()
        redis_health = self.check_redis_health()
        api_health = self.check_api_health()
        
        report['components'] = {
            'database': db_health,
            'redis': redis_health,
            'external_api': api_health
        }
        
        # Update overall status
        unhealthy_components = [
            comp for comp in report['components'].values() 
            if comp['status'] != 'healthy'
        ]
        
        if unhealthy_components:
            report['overall_status'] = 'unhealthy'
            report['issues'].extend([
                comp['message'] for comp in unhealthy_components
            ])
        
        # Add processing statistics
        report['statistics'] = self.get_processing_statistics()
        
        # Check for stuck batches
        stuck_batches = self.get_stuck_batches()
        if stuck_batches:
            report['issues'].append(f"Found {len(stuck_batches)} potentially stuck batches")
            report['stuck_batches'] = stuck_batches
        
        return report

class PerformanceMonitor:
    """Performance monitoring for batch processing"""
    
    def __init__(self):
        self.db_manager = DatabaseManager()
    
    def get_throughput_metrics(self, hours: int = 24) -> Dict[str, Any]:
        """Get throughput metrics for specified time period"""
        try:
            with self.db_manager.get_session() as session:
                from sqlalchemy import text
                
                query = text("""
                    SELECT 
                        EXTRACT(HOUR FROM updated_at) as hour,
                        COUNT(*) as records_processed,
                        AVG(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) as success_rate
                    FROM batch_data_table 
                    WHERE updated_at >= SYSTIMESTAMP - INTERVAL :hours HOUR
                    AND status IN ('COMPLETED', 'FAILED')
                    GROUP BY EXTRACT(HOUR FROM updated_at)
                    ORDER BY hour
                """)
                
                result = session.execute(query, {'hours': hours})
                
                hourly_metrics = []
                for row in result.fetchall():
                    hourly_metrics.append({
                        'hour': int(row.hour),
                        'records_processed': row.records_processed,
                        'success_rate': float(row.success_rate) if row.success_rate else 0
                    })
                
                # Calculate overall metrics
                total_processed = sum(metric['records_processed'] for metric in hourly_metrics)
                avg_hourly_throughput = total_processed / hours if hours > 0 else 0
                
                return {
                    'period_hours': hours,
                    'total_processed': total_processed,
                    'avg_hourly_throughput': round(avg_hourly_throughput, 2),
                    'hourly_breakdown': hourly_metrics,
                    'timestamp': datetime.now().isoformat()
                }
                
        except Exception as e:
            logger.error(f"Failed to get throughput metrics: {str(e)}")
            return {
                'error': f'Failed to get metrics: {str(e)}',
                'timestamp': datetime.now().isoformat()
            }

if __name__ == "__main__":
    import sys
    
    # Setup logging
    logging.basicConfig(level=logging.INFO)
    
    if len(sys.argv) < 2:
        print("Usage: python monitoring.py <command>")
        print("Commands: health, performance, stuck-batches")
        sys.exit(1)
    
    command = sys.argv[1]
    
    try:
        if command == "health":
            monitor = HealthMonitor()
            report = monitor.generate_health_report()
            print(json.dumps(report, indent=2))
            
        elif command == "performance":
            hours = int(sys.argv[2]) if len(sys.argv) > 2 else 24
            monitor = PerformanceMonitor()
            metrics = monitor.get_throughput_metrics(hours)
            print(json.dumps(metrics, indent=2))
            
        elif command == "stuck-batches":
            hours = int(sys.argv[2]) if len(sys.argv) > 2 else 2
            monitor = HealthMonitor()
            stuck = monitor.get_stuck_batches(hours)
            print(json.dumps(stuck, indent=2))
            
        else:
            print(f"Unknown command: {command}")
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"Command failed: {str(e)}")
        sys.exit(1)