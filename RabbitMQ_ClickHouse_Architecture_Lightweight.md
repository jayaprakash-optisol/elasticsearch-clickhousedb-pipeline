# 🐰 Alternative Data Synchronization Architecture (Lightweight)

## RabbitMQ + ClickHouse Native Table Engine

---

### 📊 High-Level Flow

```
Elasticsearch Service → RabbitMQ Queues → ClickHouse RabbitMQ Table Engine → ClickHouse
```

---

## 📋 1. Overview

This approach implements a **lightweight, operationally simple data-ingestion pipeline** that synchronizes data from **Elasticsearch (ES)** into **ClickHouse (CH)** using **RabbitMQ** as the message broker and **ClickHouse's native RabbitMQ table engine** for direct consumption.

### Key Benefits

✅ Eliminates the need for both a custom consumer service AND Kafka Connect infrastructure  
✅ Leverages ClickHouse's native integration—no middleware required  
✅ Simpler operational footprint compared to Kafka-based solutions  
✅ Suitable for moderate throughput workloads (< 100K messages/sec)

---

## ✨ 2. Why This Is Optimal (For Lightweight Use Cases)

| Benefit                            | Description                                                                |
| :--------------------------------- | :------------------------------------------------------------------------- |
| **🪶 Minimal Infrastructure**      | Only RabbitMQ + ClickHouse—no Kafka Connect, Kafka brokers, or Zookeeper.  |
| **🔌 Native Integration**          | ClickHouse RabbitMQ engine consumes directly—no custom code or connectors. |
| **💰 Lower Resource Footprint**    | RabbitMQ is lighter than Kafka for moderate workloads.                     |
| **⚡ Faster Time-to-Production**   | Less infrastructure to configure and maintain.                             |
| **🎯 Simpler Operations**          | Fewer moving parts = easier debugging and monitoring.                      |
| **🔄 Familiar Messaging Patterns** | RabbitMQ's queue-based model is well-understood and widely adopted.        |

---

## ⚠️ 3. Trade-offs vs Kafka Approach

| Aspect                      | RabbitMQ Approach                    | Kafka Approach                            |
| :-------------------------- | :----------------------------------- | :---------------------------------------- |
| **📈 Throughput Ceiling**   | ~100K msgs/sec (single node)         | Millions msgs/sec (distributed)           |
| **🔄 Replay Capability**    | Limited (queue-based, not log-based) | Full replay from any offset               |
| **💾 Retention**            | Queue-based (consumers must keep up) | Time/size-based log retention             |
| **🏗️ Scalability Model**    | Vertical + clustering                | Horizontal partitioning                   |
| **🔧 Operational Maturity** | Mature, simpler for smaller scale    | More complex, better for massive scale    |
| **📊 Consumer Integration** | ClickHouse native table engine       | Requires Kafka Connect or custom consumer |

**Recommended Use Case:**

- Choose **RabbitMQ** if throughput < 50K msgs/sec and you need simplicity
- Choose **Kafka** if throughput > 100K msgs/sec or you need long-term replay/analytics

---

## 🏛️ 4. Architecture Components

### 4.1 Elasticsearch Service

**Role:** Event Producer

- Exports documents or change events as **canonical JSON** messages
- Publishes to **one RabbitMQ exchange per entity type** with routing keys
- Includes metadata fields:
  - `event_id` - Unique event identifier
  - `entity_id` - Entity identifier
  - `event_type` - Type of event (create, update, delete)
  - `source_ts` - Source timestamp

### 4.2 RabbitMQ Cluster

**Role:** Message Broker

- Acts as a **reliable message broker** between ES and CH
- **Exchange Types:**
  - **Topic Exchange** for flexible routing
  - **Durable queues** for persistence
- **Features:**
  - Message persistence (survives broker restarts)
  - Dead Letter Exchanges (DLX) for failed messages
  - TTL and priority support
  - Acknowledgment-based delivery
- **High Availability:**
  - Mirrored/Quorum queues for redundancy
  - Cluster replication

### 4.3 ClickHouse RabbitMQ Table Engine

**Role:** Native Consumer Layer

- **No separate consumer service needed**—ClickHouse pulls directly from RabbitMQ
- Configured as a **RabbitMQ table** that acts as a streaming source
- **Configuration Options:**
  ```sql
  CREATE TABLE queue_table (
    event_id String,
    entity_id String,
    event_type String,
    source_ts DateTime64,
    payload String
  ) ENGINE = RabbitMQ
  SETTINGS
    rabbitmq_host_port = 'rabbitmq:5672',
    rabbitmq_exchange_name = 'es_events',
    rabbitmq_routing_key_list = 'patients,transactions,logs',
    rabbitmq_format = 'JSONEachRow',
    rabbitmq_num_consumers = 4,
    rabbitmq_queue_base = 'clickhouse_consumer';
  ```

### 4.4 ClickHouse

**Role:** Data Warehouse & Serving Layer

#### Data Flow Within ClickHouse:

```
RabbitMQ Table Engine → Materialized Views → Serving Tables
```

- **📥 RabbitMQ Tables:** Virtual tables that consume from RabbitMQ queues (not stored)
- **🔄 Materialized Views:** Transform and persist data into serving tables
- **📤 Serving Tables:** ReplacingMergeTree or MergeTree for efficient queries
- **⚡ ClickHouse Proxy:** Remains for synchronous operations only

### 4.5 Monitoring & Governance

**Observability:**

- **RabbitMQ Metrics:** Queue depth, consumer rate, message rates, DLX counts
- **ClickHouse Metrics:** Insert rates, parts/merges, table sizes
- **Integration:** Prometheus exporters for both RabbitMQ and ClickHouse

**Security:**

- TLS for RabbitMQ connections
- Authentication via username/password or X.509 certificates
- Secrets managed via Vault or Kubernetes Secrets

**Governance:**

- Message schema validation at producer level
- Optional: JSON Schema validation in RabbitMQ queues

---

## 📐 5. Data Flow Diagram

![RabbitMQ + ClickHouse Architecture Diagram](rabbitmq-diagram.png)

### Step 6: Monitoring & Alerting

**RabbitMQ Dashboards:**

- Queue depth (alert if > 10K)
- Consumer rate
- Message publish rate
- DLQ growth

**ClickHouse Dashboards:**

- Insert rates per table
- Parts and merges
- Query latency
- Table sizes

**Alerts:**

- DLQ message count > threshold
- Queue depth consistently growing
- Consumer lag > 5 minutes
- ClickHouse insert failures

---

## ⚖️ 7. Key Advantages vs Custom Consumer

| Aspect                         | RabbitMQ + Native Engine      | Custom Consumer                     |
| :----------------------------- | :---------------------------- | :---------------------------------- |
| **💻 Code Maintenance**        | Zero code (built-in engine)   | Continuous development & bug fixing |
| **📍 Offset Management**       | Automatic by ClickHouse       | Manual in custom logic              |
| **🔄 Retries / DLQ**           | Built-in via RabbitMQ DLX     | Must be developed and tested        |
| **📊 Monitoring**              | RabbitMQ + ClickHouse metrics | Custom instrumentation              |
| **⚡ Throughput Optimization** | Configurable consumer count   | Requires custom tuning              |
| **🚀 Deployment Complexity**   | Single ClickHouse deployment  | Separate service to deploy          |

## 📚 12. Additional Resources

- [ClickHouse RabbitMQ Engine Documentation](https://clickhouse.com/docs/en/engines/table-engines/integrations/rabbitmq)
- [RabbitMQ Best Practices](https://www.rabbitmq.com/documentation.html)
- [RabbitMQ High Availability](https://www.rabbitmq.com/ha.html)
- [ClickHouse Materialized Views](https://clickhouse.com/docs/en/sql-reference/statements/create/view#materialized-view)

---
