# Distributed Ad Event Analytics Pipeline

A real-time ad event analytics system that simulates campaign events, streams them through Kafka, and processes live campaign metrics using PySpark Structured Streaming.

## Tech Stack

- Python
- Apache Kafka
- PySpark / Spark Structured Streaming
- Docker
- Pandas
- CSV batch processing

## System Architecture

```text
Ad Event Producer
        |
        v
Kafka Topic: ad-events
        |
        v
Spark Structured Streaming
        |
        v
Real-Time Campaign Metrics