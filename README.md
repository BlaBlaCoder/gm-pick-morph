# WorkflowProject

A Spring Boot + Temporal + Kafka example application for managing pick workflows.

## Tech stack
- Java 17 / Spring Boot
- Temporal server + Temporal UI
- Kafka + Zookeeper
- PostgreSQL (for Temporal persistence)
- Docker & Docker Compose

## Running with Docker
From the project root:
docker-compose down && ./mvnw clean package -DskipTests && docker-compose up --build -d       



Services:
- App: http://localhost:9191
- Temporal UI: http://localhost:8080
- Temporal gRPC: localhost:7233
- Kafka: localhost:9092

To stop everything:

```bash
docker compose down
```

## Autoscaler

This repository includes an autoscaler script (`autoscale.sh`) that monitors the `spring-temporal` container memory and scales the Docker Swarm service when needed.

Quick start (with Swarm):

```bash
# ensure Docker Swarm is active (init if not)
docker info --format '{{.Swarm.LocalNodeState}}' | grep -q active || docker swarm init

# start services
docker compose up -d

# run autoscaler (background)
./autoscale.sh > autoscale.log 2>&1 &

# watch autoscaler logs
tail -f autoscale.log
```

If you don't enable Swarm, run `./autoscale.sh` — it will operate in monitor-only mode and log a warning recommending `docker swarm init` to enable scaling.

## Local build (without Docker)

```bash
./mvnw clean package -DskipTests
```

The packaged JAR will be in `target/`.

## Project layout
- `src/main/java/com/temporallearn/spring_temporal` – Spring Boot app, workflows, activities, listeners
- `src/main/resources` – configuration (application.properties)
- `src/main/proto` – gRPC proto (`butler_core.proto`)
- `docker-compose.yml` – local stack (Temporal, Kafka, Postgres, app, UI)
- `Dockerfile` – multi-stage build for the app image

## Notes
- The original package name `com.temporallearn.spring-temporal` was corrected to `com.temporallearn.spring_temporal`.
