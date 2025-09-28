FROM python:3.9-slim

# Set environment variables
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    libaio1 \
    libaio-dev \
    unzip \
    wget \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Download and install Oracle Instant Client
RUN wget https://download.oracle.com/otn_software/linux/instantclient/1923000/instantclient-basic-linux.x64-19.23.0.0.0dbru.zip \
    && wget https://download.oracle.com/otn_software/linux/instantclient/1923000/instantclient-sdk-linux.x64-19.23.0.0.0dbru.zip \
    && unzip instantclient-basic-linux.x64-19.23.0.0.0dbru.zip \
    && unzip instantclient-sdk-linux.x64-19.23.0.0.0dbru.zip \
    && mv instantclient_19_23 /opt/oracle \
    && rm instantclient-basic-linux.x64-19.23.0.0.0dbru.zip \
    && rm instantclient-sdk-linux.x64-19.23.0.0.0dbru.zip

# Set Oracle environment variables
ENV ORACLE_HOME=/opt/oracle
ENV LD_LIBRARY_PATH=$ORACLE_HOME:$LD_LIBRARY_PATH
ENV PATH=$ORACLE_HOME:$PATH

# Set working directory
WORKDIR /app

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY luigi_batch_processor/ ./luigi_batch_processor/
COPY config/ ./config/
COPY .env .env

# Create necessary directories
RUN mkdir -p logs outputs

# Set permissions
RUN chmod +x luigi_batch_processor/*.py

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "from luigi_batch_processor.monitoring import HealthMonitor; \
                   monitor = HealthMonitor(); \
                   report = monitor.generate_health_report(); \
                   exit(0 if report['overall_status'] == 'healthy' else 1)"

# Default command
CMD ["python", "-m", "luigi_batch_processor.main", "--workflow", "push"]