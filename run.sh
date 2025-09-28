#!/bin/bash

# Luigi Batch Processor Startup Script

set -e

# Configuration
LUIGI_CONFIG_PATH="config/luigi.cfg"
LUIGI_LOG_PATH="logs/luigi.log"
LUIGI_SCHEDULER_HOST="localhost"
LUIGI_SCHEDULER_PORT="8082"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

echo_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

echo_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to check if Luigi scheduler is running
check_scheduler() {
    if curl -s "http://${LUIGI_SCHEDULER_HOST}:${LUIGI_SCHEDULER_PORT}" > /dev/null 2>&1; then
        return 0
    else
        return 1
    fi
}

# Function to start Luigi scheduler
start_scheduler() {
    echo_info "Starting Luigi scheduler..."
    
    # Create logs directory if it doesn't exist
    mkdir -p logs
    
    # Start Luigi scheduler in background
    luigid --background \
           --port ${LUIGI_SCHEDULER_PORT} \
           --logdir logs \
           --state-path logs/luigi_state.pickle &
    
    # Wait for scheduler to start
    sleep 3
    
    if check_scheduler; then
        echo_info "Luigi scheduler started successfully on port ${LUIGI_SCHEDULER_PORT}"
    else
        echo_error "Failed to start Luigi scheduler"
        exit 1
    fi
}

# Function to stop Luigi scheduler
stop_scheduler() {
    echo_info "Stopping Luigi scheduler..."
    
    # Find and kill Luigi scheduler process
    LUIGI_PID=$(pgrep -f "luigid.*--port ${LUIGI_SCHEDULER_PORT}" || true)
    
    if [ -n "$LUIGI_PID" ]; then
        kill $LUIGI_PID
        echo_info "Luigi scheduler stopped (PID: $LUIGI_PID)"
    else
        echo_warn "Luigi scheduler is not running"
    fi
}

# Function to run batch processing workflow
run_batch_processor() {
    local batch_size=${1:-10}
    local scheduling_mode=${2:-"dynamic"}
    
    echo_info "Running batch processor workflow..."
    echo_info "Batch size: $batch_size"
    echo_info "Scheduling mode: $scheduling_mode"
    
    # Check if scheduler is running
    if ! check_scheduler; then
        echo_warn "Luigi scheduler not running, starting it..."
        start_scheduler
    fi
    
    # Run the workflow
    if [ "$scheduling_mode" = "fixed" ]; then
        python -m luigi_batch_processor.main --workflow push --batch-size $batch_size --fixed-intervals
    else
        python -m luigi_batch_processor.main --workflow push --batch-size $batch_size --dynamic-scheduling
    fi
}

# Function to run fetch workflow
run_fetch_workflow() {
    echo_info "Running batch fetch workflow..."
    
    # Check if scheduler is running
    if ! check_scheduler; then
        echo_warn "Luigi scheduler not running, starting it..."
        start_scheduler
    fi
    
    # Run the fetch workflow
    python -m luigi_batch_processor.main --workflow fetch
}

# Function to check system dependencies
check_dependencies() {
    echo_info "Checking system dependencies..."
    
    # Check Python
    if ! command -v python &> /dev/null; then
        echo_error "Python is not installed"
        exit 1
    fi
    
    # Check if required Python packages are installed
    python -c "import luigi, cx_Oracle, requests, redis, sqlalchemy" 2>/dev/null || {
        echo_error "Required Python packages are missing. Run: pip install -r requirements.txt"
        exit 1
    }
    
    # Check if Oracle client is available
    python -c "import cx_Oracle; print('Oracle client version:', cx_Oracle.clientversion())" 2>/dev/null || {
        echo_warn "Oracle client not properly configured"
    }
    
    # Check Redis connection
    python -c "
import redis
from luigi_batch_processor.config import RedisConfig
try:
    r = redis.Redis(**RedisConfig.get_connection_params())
    r.ping()
    print('Redis connection: OK')
except Exception as e:
    print('Redis connection: FAILED -', str(e))
" 2>/dev/null || echo_warn "Could not check Redis connection"
    
    echo_info "Dependency check completed"
}

# Function to setup database schema
setup_database() {
    echo_info "Setting up database schema..."
    
    python -c "
from luigi_batch_processor.database import DatabaseManager
from sqlalchemy import text

db = DatabaseManager()

# Create batch_data_table if it doesn't exist
create_table_sql = '''
CREATE TABLE IF NOT EXISTS batch_data_table (
    id NUMBER PRIMARY KEY,
    data_payload CLOB,
    metadata CLOB,
    status VARCHAR2(50) DEFAULT 'PENDING',
    batch_id VARCHAR2(100),
    retry_count NUMBER DEFAULT 0,
    created_at TIMESTAMP DEFAULT SYSTIMESTAMP,
    updated_at TIMESTAMP DEFAULT SYSTIMESTAMP
)
'''

try:
    with db.get_session() as session:
        session.execute(text(create_table_sql))
        print('Database schema setup completed')
except Exception as e:
    print('Database setup failed:', str(e))
" || echo_error "Database setup failed"
}

# Function to show status
show_status() {
    echo_info "Luigi Batch Processor Status"
    echo "=================================="
    
    # Check scheduler status
    if check_scheduler; then
        echo_info "Luigi Scheduler: RUNNING (http://${LUIGI_SCHEDULER_HOST}:${LUIGI_SCHEDULER_PORT})"
    else
        echo_warn "Luigi Scheduler: NOT RUNNING"
    fi
    
    # Check last run logs
    if [ -f "$LUIGI_LOG_PATH" ]; then
        echo_info "Last log entries:"
        tail -5 "$LUIGI_LOG_PATH"
    fi
}

# Main script logic
case "${1:-}" in
    "start-scheduler")
        start_scheduler
        ;;
    "stop-scheduler")
        stop_scheduler
        ;;
    "run-processor")
        run_batch_processor ${2:-10} ${3:-"dynamic"}
        ;;
    "run-fetch")
        run_fetch_workflow
        ;;
    "check-deps")
        check_dependencies
        ;;
    "setup-db")
        setup_database
        ;;
    "status")
        show_status
        ;;
    "help"|"--help"|"-h"|"")
        echo "Luigi Batch Processor Management Script"
        echo ""
        echo "Usage: $0 <command> [options]"
        echo ""
        echo "Commands:"
        echo "  start-scheduler              Start Luigi scheduler daemon"
        echo "  stop-scheduler               Stop Luigi scheduler daemon"
        echo "  run-processor [size] [mode]  Run batch processor workflow"
        echo "                               size: batch size (default: 10)"
        echo "                               mode: dynamic|fixed (default: dynamic)"
        echo "  run-fetch                    Run batch fetch workflow"
        echo "  check-deps                   Check system dependencies"
        echo "  setup-db                     Setup database schema"
        echo "  status                       Show system status"
        echo "  help                         Show this help message"
        echo ""
        echo "Examples:"
        echo "  $0 start-scheduler"
        echo "  $0 run-processor 20 dynamic"
        echo "  $0 run-fetch"
        echo "  $0 status"
        ;;
    *)
        echo_error "Unknown command: $1"
        echo "Run '$0 help' for usage information"
        exit 1
        ;;
esac