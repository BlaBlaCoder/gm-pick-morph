# TemporalProjectWorkflowManagement

A Spring Boot + Temporal + Kafka application for managing pick-instruction workflows, with auto-scaling, load balancing, and API rate limiting.

## Tech stack

| Component | Technology |
|---|---|
| App | Java 17 / Spring Boot 3 |
| Workflow engine | Temporal (auto-setup 1.22.0) |
| Messaging | Apache Kafka |
| Database | PostgreSQL 15 (Temporal persistence) |
| Load balancer | Nginx (rate limiting + round-robin) |
| Config | Consul (optional; defaults used when unavailable) |
| gRPC | Butler Core integration (mock mode available) |
| Container | Docker / Docker Compose |

## Architecture

```
Client
  │
  ▼
Nginx :9191  ──── rate limit: 20 req/s per IP (burst 50)
  │                          round-robin across replicas
  ▼
spring-temporal :9191  ──── mem_limit: 5g
  ├── Temporal worker  ────► Temporal server :7233
  ├── Kafka consumer   ────► Kafka (my-topic, 5 partitions)
  └── gRPC client      ────► Butler Core :9090 (or mock)
```

Auto-scaler monitors container memory every 30 s and scales via Docker Swarm when usage exceeds 5 GB.

## Prerequisites

```bash
# Create external Docker networks (one-time)
docker network create temporal-network
docker network create net-dev-gm-core
```

## Running with Docker Compose

```bash
# Build and start all services
docker compose up -d --build

# Check status
docker compose ps

# Health check
curl http://localhost:9191/actuator/health
```

## Service endpoints

| Service | URL |
|---|---|
| Spring API | http://localhost:9191 |
| Health check | http://localhost:9191/actuator/health |
| Temporal UI | http://localhost:8081 |
| Temporal gRPC | localhost:7233 |
| PostgreSQL | localhost:55432 |

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `gm-kafka:9092` | Kafka broker address |
| `TEMPORAL_SERVICE_ADDRESS` | `temporal:7233` | Temporal server address |
| `BUTLER_CORE_GRPC_ADDRESS` | `gmc_butler_server:9090` | Butler Core gRPC host |
| `BUTLER_CORE_GRPC_MOCK_ENABLED` | `true` | Set `false` when real Butler Core is reachable |
| `BUTLER_CORE_GRPC_TIMEOUT` | `30` | gRPC timeout in seconds |

## Connecting real Butler Core

```bash
BUTLER_CORE_GRPC_MOCK_ENABLED=false docker compose up -d
```

## Auto-scaling (Docker Swarm)

The `autoscale.sh` script monitors container memory and scales replicas up/down automatically.

```bash
# Initialize Swarm (one-time)
docker swarm init

# Deploy as a Swarm stack
docker stack deploy -c docker-compose.yml spring-temporal

# Start the autoscaler in the background
./autoscale.sh &
```

| Setting | Value |
|---|---|
| Scale-up threshold | 5 GB memory |
| Scale-down threshold | 3 GB memory |
| Max replicas | 5 |
| Cooldown between scale events | 120 s |
| Poll interval | 30 s |

Override defaults:
```bash
THRESHOLD_GB=4 MAX_REPLICAS=10 POLL_INTERVAL=15 ./autoscale.sh
```

## Rate limiting (Nginx)

| Limit | Value |
|---|---|
| Requests per second per IP | 20 |
| Burst queue | 50 |
| Over-limit response | HTTP 429 |

Response headers `X-RateLimit-Limit` and `X-RateLimit-Burst` are returned on every API call.
Health check endpoint (`/actuator/health`) is exempt from rate limiting.

## Kafka topic partitioning

`my-topic` is created with **5 partitions** matching `MAX_REPLICAS`. Each scaled replica is assigned its own partition by Kafka's consumer group rebalancing — no duplicate message processing.

| Topic | Partitions | Consumer group |
|---|---|---|
| `my-topic` | 5 | `my-consumer-group-id` |
| `transaction-updates-topic` | Consul config | — |
| `validation-results-topic` | Consul config | — |

## Docker image

Built via multi-stage Dockerfile:
- Build stage: `maven:3.9-eclipse-temurin-17`
- Runtime stage: `eclipse-temurin:17-jre` (~158 MB)
- Runs as non-root user `appuser`
- JVM flags: `-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:InitialRAMPercentage=50.0`

## Project layout

```
├── Dockerfile                  Multi-stage app image
├── docker-compose.yml          Full local stack
├── nginx.conf                  Rate limiting + load balancer config
├── autoscale.sh                Memory-based autoscaler script
└── src/main/java/com/temporallearn/spring_temporal/
    ├── config/
    │   ├── Kafka/              Kafka producer/consumer/topic config
    │   ├── temporal/           Temporal worker + client config
    │   └── grpc/               gRPC security config (CVE-2025-55163)
    ├── activities/             Temporal activity implementations
    ├── workflow/               Temporal workflow implementations
    ├── downstream/listener/    Kafka consumers
    ├── upstream/listener/      Kafka consumers
    ├── service/                Business logic
    └── dto/                    Data transfer objects
```

## Stopping

```bash
docker compose down
```
