# Real-Time Distributed Data Pipeline 🚀
**Airflow | Kafka | Apache Spark | Python | Cassandra | Docker**

An end-to-end, fault-tolerant data pipeline that ingests real-time API data, streams it through a distributed message broker, processes it on the fly using a Spark Master-Worker cluster, and loads it into a NoSQL database. The entire architecture is 100% containerized and orchestrated via Docker Compose.

---

## 🏗️ Architecture Overview

The pipeline follows a modern streaming architecture:

1. **Data Ingestion (Apache Airflow):** A scheduled DAG fetches live user data from the `randomuser.me` API. It formats the JSON payload, generates a unique UUID, and acts as a Producer.
2. **Message Broker (Confluent Kafka):** The data is streamed into a Kafka topic (`users_created`) hosted on a local broker, acting as a highly available buffer between ingestion and processing.
3. **Stream Processing (Apache Spark):** A PySpark Structured Streaming application (running on a Master/Worker cluster) acts as the Consumer. It continuously polls Kafka, enforces schema validation, and transforms the raw stream.
4. **Data Storage (Apache Cassandra):** The processed data is written in real-time to a Cassandra NoSQL database, optimized with secondary indexes for rapid querying.

## ✨ Key Engineering Features

* **Automated Schema Migration:** Utilizes an ephemeral Bootstrap container (`cassandra-init`) that waits for the database health check, builds the Keyspace and Tables, and gracefully exits.
* **Smart "Dead Man's Switch":** Custom Python monitoring logic that tracks the Spark stream's `lastProgress`. If Kafka goes quiet for 15 seconds after the initial data arrives, Spark automatically and cleanly shuts down its executors to free up cluster resources.
* **Fault-Tolerant Execution:** Implements Docker's `restart: on-failure` policies paired with dynamic Maven package injection (`spark.jars.packages`) to ensure the Spark job automatically recovers from race conditions or missing topics.
* **Native Integration:** Bypasses legacy Python database drivers in favor of the official DataStax Spark-Cassandra Maven connector, allowing for lightning-fast, native JVM data loading.

---

## 🛠️ Tech Stack
* **Language:** Python 3.x, SQL (CQL)
* **Orchestration:** Docker, Docker Compose
* **Workflow Management:** Apache Airflow
* **Message Broker:** Confluent Kafka, Zookeeper
* **Stream Processing:** Apache Spark (Structured Streaming)
* **Database:** Apache Cassandra

---

## 🚀 Getting Started

### Prerequisites
* Docker and Docker Compose installed on your machine.
* Minimum 4GB of RAM allocated to Docker.

### Installation & Execution

**1. Clone the repository:**
```bash
git clone [https://github.com/yourusername/your-repo-name.git](https://github.com/yourusername/your-repo-name.git)
cd your-repo-name
```

**2. Boot the infrastructure:**
```bash
docker compose up -d
```

**3. Boot the infrastructure:**
* Open your browser and navigate to the Airflow UI at http://localhost:8080
* Turn on the user_automation DAG and trigger it.

**4. Verfiy the data:**
```bash
docker compose exec cassandra_db cqlsh -u cassandra -p cassandra -e "SELECT id, first_name, last_name, email FROM spark_streams.created_users LIMIT 10;"
```

**5. Teardown:**
```bash
docker compose down
```
