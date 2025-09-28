# Luigi Batch Processor - Production Deployment Guide

## Kubernetes Deployment

### Prerequisites
- Kubernetes cluster (v1.20+)
- kubectl configured
- Docker registry access
- Helm 3.x (optional, for advanced deployments)

### Deployment Files

#### 1. Namespace
```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: luigi-batch-processor
```

#### 2. ConfigMap
```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: luigi-config
  namespace: luigi-batch-processor
data:
  luigi.cfg: |
    [core]
    default-scheduler-host = luigi-scheduler-service
    default-scheduler-port = 8082
    
    [task_history]
    db_connection = sqlite:///logs/luigi_task_history.db
    
    [batch_processor]
    oracle_connection_pool_size = 10
    max_retries = 3
    retry_delay = 60
    
    [worker]
    keep_alive = true
    count = 4
    timeout = 3600
```

#### 3. Secret
```yaml
apiVersion: v1
kind: Secret
metadata:
  name: luigi-secrets
  namespace: luigi-batch-processor
type: Opaque
stringData:
  ORACLE_PASSWORD: "your_oracle_password"
  REDIS_PASSWORD: "your_redis_password"
  API_KEY: "your_api_key"
```

#### 4. Luigi Scheduler Deployment
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: luigi-scheduler
  namespace: luigi-batch-processor
spec:
  replicas: 1
  selector:
    matchLabels:
      app: luigi-scheduler
  template:
    metadata:
      labels:
        app: luigi-scheduler
    spec:
      containers:
      - name: luigi-scheduler
        image: python:3.9-slim
        command:
          - bash
          - -c
          - |
            pip install luigi &&
            luigid --port 8082 --logdir /logs --state-path /logs/luigi_state.pickle
        ports:
        - containerPort: 8082
        volumeMounts:
        - name: logs
          mountPath: /logs
        resources:
          requests:
            memory: "256Mi"
            cpu: "250m"
          limits:
            memory: "512Mi"
            cpu: "500m"
      volumes:
      - name: logs
        persistentVolumeClaim:
          claimName: luigi-logs-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: luigi-scheduler-service
  namespace: luigi-batch-processor
spec:
  selector:
    app: luigi-scheduler
  ports:
  - port: 8082
    targetPort: 8082
  type: ClusterIP
```

#### 5. Redis Deployment
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: redis
  namespace: luigi-batch-processor
spec:
  replicas: 1
  selector:
    matchLabels:
      app: redis
  template:
    metadata:
      labels:
        app: redis
    spec:
      containers:
      - name: redis
        image: redis:7-alpine
        ports:
        - containerPort: 6379
        volumeMounts:
        - name: redis-data
          mountPath: /data
        resources:
          requests:
            memory: "128Mi"
            cpu: "100m"
          limits:
            memory: "256Mi"
            cpu: "200m"
      volumes:
      - name: redis-data
        persistentVolumeClaim:
          claimName: redis-data-pvc
---
apiVersion: v1
kind: Service
metadata:
  name: redis-service
  namespace: luigi-batch-processor
spec:
  selector:
    app: redis
  ports:
  - port: 6379
    targetPort: 6379
  type: ClusterIP
```

#### 6. Luigi Worker Deployment
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: luigi-worker
  namespace: luigi-batch-processor
spec:
  replicas: 3
  selector:
    matchLabels:
      app: luigi-worker
  template:
    metadata:
      labels:
        app: luigi-worker
    spec:
      containers:
      - name: luigi-worker
        image: your-registry/luigi-batch-processor:latest
        env:
        - name: LUIGI_SCHEDULER_HOST
          value: "luigi-scheduler-service"
        - name: REDIS_HOST
          value: "redis-service"
        - name: ORACLE_HOST
          value: "your-oracle-host"
        - name: ORACLE_USERNAME
          value: "batch_user"
        - name: ORACLE_PASSWORD
          valueFrom:
            secretKeyRef:
              name: luigi-secrets
              key: ORACLE_PASSWORD
        volumeMounts:
        - name: logs
          mountPath: /app/logs
        - name: outputs
          mountPath: /app/outputs
        - name: config
          mountPath: /app/config
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "1Gi"
            cpu: "1000m"
        livenessProbe:
          exec:
            command:
            - python
            - -c
            - "from luigi_batch_processor.monitoring import HealthMonitor; exit(0 if HealthMonitor().check_database_health()['status'] == 'healthy' else 1)"
          initialDelaySeconds: 30
          periodSeconds: 60
        readinessProbe:
          exec:
            command:
            - python
            - -c
            - "import luigi_batch_processor; exit(0)"
          initialDelaySeconds: 10
          periodSeconds: 30
      volumes:
      - name: logs
        persistentVolumeClaim:
          claimName: luigi-logs-pvc
      - name: outputs
        persistentVolumeClaim:
          claimName: luigi-outputs-pvc
      - name: config
        configMap:
          name: luigi-config
```

#### 7. Persistent Volume Claims
```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: luigi-logs-pvc
  namespace: luigi-batch-processor
spec:
  accessModes:
    - ReadWriteMany
  resources:
    requests:
      storage: 10Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: luigi-outputs-pvc
  namespace: luigi-batch-processor
spec:
  accessModes:
    - ReadWriteMany
  resources:
    requests:
      storage: 50Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: redis-data-pvc
  namespace: luigi-batch-processor
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 5Gi
```

#### 8. Horizontal Pod Autoscaler
```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: luigi-worker-hpa
  namespace: luigi-batch-processor
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: luigi-worker
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
```

#### 9. Network Policy (Optional)
```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: luigi-network-policy
  namespace: luigi-batch-processor
spec:
  podSelector:
    matchLabels:
      app: luigi-worker
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - podSelector:
        matchLabels:
          app: luigi-scheduler
  egress:
  - to:
    - podSelector:
        matchLabels:
          app: luigi-scheduler
    ports:
    - protocol: TCP
      port: 8082
  - to:
    - podSelector:
        matchLabels:
          app: redis
    ports:
    - protocol: TCP
      port: 6379
  - to: []
    ports:
    - protocol: TCP
      port: 1521  # Oracle
    - protocol: TCP
      port: 443   # HTTPS API calls
    - protocol: TCP
      port: 80    # HTTP API calls
```

### Deployment Commands

1. **Create namespace and deploy all resources:**
```bash
kubectl create namespace luigi-batch-processor
kubectl apply -f kubernetes/ -n luigi-batch-processor
```

2. **Build and push Docker image:**
```bash
docker build -t your-registry/luigi-batch-processor:latest .
docker push your-registry/luigi-batch-processor:latest
```

3. **Monitor deployment:**
```bash
kubectl get pods -n luigi-batch-processor -w
kubectl logs -f deployment/luigi-worker -n luigi-batch-processor
```

4. **Access Luigi web interface:**
```bash
kubectl port-forward service/luigi-scheduler-service 8082:8082 -n luigi-batch-processor
```

### Monitoring and Observability

#### 1. ServiceMonitor (if using Prometheus)
```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: luigi-metrics
  namespace: luigi-batch-processor
spec:
  selector:
    matchLabels:
      app: luigi-worker
  endpoints:
  - port: metrics
    interval: 30s
    path: /metrics
```

#### 2. Grafana Dashboard Configuration
```json
{
  "dashboard": {
    "title": "Luigi Batch Processor",
    "panels": [
      {
        "title": "Processing Rate",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(luigi_tasks_completed_total[5m])",
            "legendFormat": "Tasks Completed/sec"
          }
        ]
      },
      {
        "title": "Error Rate",
        "type": "graph", 
        "targets": [
          {
            "expr": "rate(luigi_tasks_failed_total[5m])",
            "legendFormat": "Tasks Failed/sec"
          }
        ]
      }
    ]
  }
}
```

### Backup and Disaster Recovery

#### 1. Database Backup Job
```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: oracle-backup
  namespace: luigi-batch-processor
spec:
  schedule: "0 2 * * *"  # Daily at 2 AM
  jobTemplate:
    spec:
      template:
        spec:
          containers:
          - name: backup
            image: your-registry/oracle-backup:latest
            command:
            - /bin/bash
            - -c
            - |
              expdp batch_user/password@oracle-host:1521/XEPDB1 \
              DIRECTORY=backup_dir \
              DUMPFILE=luigi_backup_$(date +%Y%m%d).dmp \
              LOGFILE=luigi_backup_$(date +%Y%m%d).log
          restartPolicy: OnFailure
```

#### 2. Redis Backup
```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: redis-backup
  namespace: luigi-batch-processor
spec:
  schedule: "0 1 * * *"  # Daily at 1 AM
  jobTemplate:
    spec:
      template:
        spec:
          containers:
          - name: backup
            image: redis:7-alpine
            command:
            - /bin/bash
            - -c
            - |
              redis-cli -h redis-service --rdb /backup/redis_$(date +%Y%m%d).rdb
            volumeMounts:
            - name: backup-storage
              mountPath: /backup
          volumes:
          - name: backup-storage
            persistentVolumeClaim:
              claimName: backup-pvc
          restartPolicy: OnFailure
```

### Security Best Practices

1. **Use secrets for sensitive data**
2. **Implement network policies**
3. **Enable RBAC**
4. **Use non-root containers**
5. **Scan images for vulnerabilities**
6. **Implement pod security policies**

### Scaling Considerations

1. **Horizontal scaling**: Adjust worker replicas based on load
2. **Vertical scaling**: Increase resource limits for individual pods
3. **Database connection pooling**: Monitor and adjust pool sizes
4. **Redis clustering**: For high availability and scalability
5. **Load balancing**: Use appropriate service types and ingress controllers

This production deployment guide provides a comprehensive setup for running the Luigi Batch Processor in a Kubernetes environment with proper monitoring, backup, and scaling capabilities.