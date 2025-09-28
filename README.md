# Luigi Batch Processor

A production-grade Luigi framework for batch processing workflow with Oracle database integration, API calls, dynamic task scheduling, and external state management.

## Features

- **Oracle Database Integration**: Seamless connection and operations with Oracle database
- **API Integration**: RESTful API calls for data submission and result retrieval
- **Dynamic Task Scheduling**: Intelligent scheduling based on API response estimated delays
- **External State Management**: Redis-based state management for batch processing
- **Dual Workflow Support**: Separate flows for data push and result fetch operations
- **Production-Ready**: Comprehensive error handling, logging, and monitoring
- **Configurable**: Flexible configuration system with environment variables
- **Scalable**: Support for concurrent batch processing with configurable limits

## Architecture

The system consists of two main workflows:

### 1. Data Push Workflow (`BatchProcessorWorkflow`)
1. Reads pending data from Oracle table
2. Updates status to "PROCESSING"
3. Sends data to external API
4. Receives batch ID and estimated delay
5. Updates status to "WAITING_RESULTS"
6. Dynamically schedules fetch tasks based on estimated delay (or fixed intervals)

### 2. Result Fetch Workflow (`BatchFetchWorkflow`)
1. Identifies batches with "WAITING_RESULTS" status
2. Fetches results from external API
3. Updates Oracle table with received data
4. Marks status as "COMPLETED"

## Project Structure

```
doc-process-batch/
├── luigi_batch_processor/
│   ├── __init__.py
│   ├── main.py              # Main entry point
│   ├── config.py            # Configuration management
│   ├── database.py          # Database operations
│   ├── api_client.py        # API client
│   └── tasks.py             # Luigi tasks
├── config/
│   ├── luigi.cfg            # Luigi configuration
│   └── logging.conf         # Logging configuration
├── tests/
│   └── test_batch_processor.py
├── logs/                    # Log files directory
├── requirements.txt         # Python dependencies
├── .env                     # Environment variables
├── run.sh                   # Startup script
└── README.md
```

## Installation

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd doc-process-batch
   ```

2. **Install Python dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure environment variables**
   ```bash
   cp .env.example .env
   # Edit .env with your configuration
   ```

4. **Setup Oracle database schema**
   ```bash
   ./run.sh setup-db
   ```

5. **Check system dependencies**
   ```bash
   ./run.sh check-deps
   ```

## Configuration

### Environment Variables (.env)

```bash
# Database Configuration
ORACLE_HOST=localhost
ORACLE_PORT=1521
ORACLE_SERVICE=XEPDB1
ORACLE_USERNAME=batch_user
ORACLE_PASSWORD=batch_password

# API Configuration
API_BASE_URL=https://test.io
API_TIMEOUT=30
API_RETRY_ATTEMPTS=3

# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=0

# Batch Processing Configuration
DEFAULT_FETCH_INTERVAL_MINUTES=10
MAX_CONCURRENT_BATCHES=5
BATCH_TIMEOUT_HOURS=24
```

### Database Schema

The system expects the following Oracle table structure:

```sql
CREATE TABLE batch_data_table (
    id NUMBER PRIMARY KEY,
    data_payload CLOB,
    metadata CLOB,
    status VARCHAR2(50) DEFAULT 'PENDING',
    batch_id VARCHAR2(100),
    retry_count NUMBER DEFAULT 0,
    created_at TIMESTAMP DEFAULT SYSTIMESTAMP,
    updated_at TIMESTAMP DEFAULT SYSTIMESTAMP
);
```

## Usage

### Starting the Luigi Scheduler

```bash
./run.sh start-scheduler
```

### Running Workflows

#### 1. Data Push Workflow (with dynamic scheduling)
```bash
./run.sh run-processor 20 dynamic
```

#### 2. Data Push Workflow (with fixed intervals)
```bash
./run.sh run-processor 10 fixed
```

#### 3. Result Fetch Workflow
```bash
./run.sh run-fetch
```

### Using Python directly

#### Data Push Workflow
```bash
python -m luigi_batch_processor.main --workflow push --batch-size 20 --dynamic-scheduling
```

#### Result Fetch Workflow
```bash
python -m luigi_batch_processor.main --workflow fetch
```

### Management Commands

```bash
# Check system status
./run.sh status

# Stop Luigi scheduler
./run.sh stop-scheduler

# Setup database schema
./run.sh setup-db

# Check dependencies
./run.sh check-deps
```

## API Integration

### Expected API Endpoints

#### 1. Batch Submission
- **URL**: `POST /batch/submit`
- **Request**: 
  ```json
  {
    "data_id": 123,
    "payload": {...},
    "metadata": {...}
  }
  ```
- **Response**: 
  ```json
  {
    "batch_id": "batch_123",
    "estimated_delay_minutes": 15,
    "status": "accepted"
  }
  ```

#### 2. Result Fetch
- **URL**: `POST /fetch`
- **Request**: 
  ```json
  {
    "batch_id": "batch_123"
  }
  ```
- **Response**: 
  ```json
  {
    "batch_id": "batch_123",
    "column1": "value1",
    "column2": "value2",
    "status": "completed"
  }
  ```

#### 3. Health Check
- **URL**: `GET /health`
- **Response**: HTTP 200 OK

## Monitoring and Logging

### Log Files
- Application logs: `logs/luigi_batch_processor.log`
- Luigi task history: `logs/luigi_task_history.db`
- Luigi scheduler logs: `logs/luigi.log`

### Luigi Web Interface
Access the Luigi web interface at: `http://localhost:8082`

### Redis State Monitoring
Monitor batch states using Redis CLI:
```bash
redis-cli
> KEYS batch:*
> GET batch:batch_123:state
```

## Error Handling

The system includes comprehensive error handling:

1. **Database Connection Issues**: Automatic connection pooling and retry logic
2. **API Failures**: Configurable retry attempts with exponential backoff
3. **Task Failures**: Automatic retry with increment counter and max retry limits
4. **State Consistency**: External state management to track batch processing status
5. **Timeout Handling**: Configurable timeouts for API calls and batch processing

## Testing

Run the test suite:
```bash
python -m pytest tests/ -v
```

Or run specific tests:
```bash
python tests/test_batch_processor.py
```

## Production Deployment

### Recommended Setup

1. **Luigi Central Scheduler**: Deploy Luigi scheduler on a dedicated server
2. **Worker Nodes**: Deploy Luigi workers on multiple nodes for scalability
3. **Database Connection Pooling**: Configure appropriate connection pool sizes
4. **Redis Clustering**: Use Redis cluster for high availability
5. **Monitoring**: Implement monitoring for task success rates and performance metrics
6. **Alerting**: Set up alerts for failed tasks and system health

### Docker Deployment

```dockerfile
FROM python:3.9-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

CMD ["python", "-m", "luigi_batch_processor.main"]
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: luigi-batch-processor
spec:
  replicas: 3
  selector:
    matchLabels:
      app: luigi-batch-processor
  template:
    metadata:
      labels:
        app: luigi-batch-processor
    spec:
      containers:
      - name: luigi-worker
        image: luigi-batch-processor:latest
        env:
        - name: LUIGI_SCHEDULER_HOST
          value: "luigi-scheduler-service"
```

## Performance Considerations

1. **Batch Size**: Adjust batch size based on system capacity and API limits
2. **Connection Pooling**: Configure database connection pool sizes appropriately
3. **Concurrent Processing**: Set `MAX_CONCURRENT_BATCHES` based on system resources
4. **Memory Management**: Monitor memory usage for large batch processing
5. **API Rate Limits**: Implement appropriate delays and retry logic for API calls

## Troubleshooting

### Common Issues

1. **Database Connection Errors**
   - Check Oracle client installation
   - Verify database credentials and connection string
   - Ensure database service is running

2. **Luigi Scheduler Connection Issues**
   - Verify scheduler is running: `./run.sh status`
   - Check firewall settings for port 8082
   - Review scheduler logs in `logs/luigi.log`

3. **API Connection Failures**
   - Verify API endpoint URLs and authentication
   - Check network connectivity
   - Review API timeout settings

4. **Redis Connection Issues**
   - Ensure Redis server is running
   - Verify Redis connection parameters
   - Check Redis authentication if enabled

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes with appropriate tests
4. Submit a pull request

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Support

For support and questions:
- Create an issue in the repository
- Review the troubleshooting section
- Check Luigi documentation: https://luigi.readthedocs.io/