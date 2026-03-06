# Consul Configuration Guide for Kafka Topics

This application now reads Kafka topic configuration from Consul using Spring Cloud Config.

## Prerequisites
- Consul running and accessible
- Spring Cloud Config dependencies (already added to pom.xml)

## Configuration Setup

### 1. Environment Variables
Set these environment variables to connect to Consul:
```bash
export CONSUL_HOST=localhost
export CONSUL_PORT=8500
```

### 2. Consul Configuration Format

Add your Kafka topic configuration to Consul using the following hierarchy:

#### Option A: Using Consul Web UI or API
Store configuration at: `config/application/kafka/topics/`

```json
{
  "kafka": {
    "topics": {
      "transactionUpdates": {
        "name": "transaction-updates-topic",
        "partitions": 3,
        "replicas": 2
      },
      "validationResults": {
        "name": "validation-results-topic",
        "partitions": 3,
        "replicas": 2
      }
    }
  }
}
```

#### Option B: Using Consul CLI
```bash
# Transaction Updates Topic
consul kv put config/application/kafka/topics/transactionUpdates/name "transaction-updates-topic"
consul kv put config/application/kafka/topics/transactionUpdates/partitions "3"
consul kv put config/application/kafka/topics/transactionUpdates/replicas "2"

# Validation Results Topic
consul kv put config/application/kafka/topics/validationResults/name "validation-results-topic"
consul kv put config/application/kafka/topics/validationResults/partitions "3"
consul kv put config/application/kafka/topics/validationResults/replicas "2"
```

#### Option C: Using JSON Configuration File
Create `consul-config.json`:
```json
{
  "datacenter": "dc1",
  "node_name": "kafka-config",
  "services": [],
  "kv": {
    "config/application/kafka/topics/transactionUpdates/name": "transaction-updates-topic",
    "config/application/kafka/topics/transactionUpdates/partitions": "3",
    "config/application/kafka/topics/transactionUpdates/replicas": "2",
    "config/application/kafka/topics/validationResults/name": "validation-results-topic",
    "config/application/kafka/topics/validationResults/partitions": "3",
    "config/application/kafka/topics/validationResults/replicas": "2"
  }
}
```

### 3. Configuration Property Mapping

The following configuration properties are read from Consul:

| Consul Key | Property | Description |
|-----------|----------|-------------|
| `kafka.topics.transactionUpdates.name` | Topic name | Name of the transaction updates topic |
| `kafka.topics.transactionUpdates.partitions` | Partitions | Number of partitions |
| `kafka.topics.transactionUpdates.replicas` | Replicas | Number of replicas |
| `kafka.topics.validationResults.name` | Topic name | Name of the validation results topic |
| `kafka.topics.validationResults.partitions` | Partitions | Number of partitions |
| `kafka.topics.validationResults.replicas` | Replicas | Number of replicas |

### 4. Starting the Application

The application will:
1. Connect to Consul at application startup (bootstrap phase)
2. Read Kafka topic configuration from Consul
3. Fall back to default values in `application.properties` if Consul is unavailable
4. Create or verify Kafka topics with the configured settings

```bash
mvn spring-boot:run
```

Or with custom Consul settings:
```bash
CONSUL_HOST=consul.example.com CONSUL_PORT=8500 mvn spring-boot:run
```

### 5. Configuration Refresh

Spring Cloud Config Consul watches for changes in Consul. To update configuration:
1. Modify values in Consul
2. The application will automatically refresh the configuration
3. The Kafka topics will be updated accordingly

### 6. Docker Compose Setup (Optional)

If running Consul in Docker:
```yaml
version: '3.8'
services:
  consul:
    image: consul:latest
    ports:
      - "8500:8500"
    command: agent -server -ui -node=server-1 -bootstrap-expect=1 -client=0.0.0.0
    environment:
      CONSUL_BIND_INTERFACE: eth0
```

## Related Files
- `KafkaTopicConfig.java` - Main configuration class
- `KafkaTopicProperties.java` - Properties mapping class
- `bootstrap.properties` - Consul bootstrap configuration
- `application.properties` - Default configuration with Consul settings
