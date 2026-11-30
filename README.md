# Monitoring výrobní linky (Kafka + Grafana)

Jednoduchý projekt pro real-time sledování dat z 5 výrobních strojů rozdělených do dvou hal. Vše běží v Dockeru (Apache Kafka, Grafana a Python generátor dat).

## Jak to spustit

1. V terminálu ve složce projektu spustit kontejnery:
   ```bash
   docker compose up -d

======================================================================================

# Real-Time Factory Monitoring (Kafka + Grafana)

A mini-project for monitoring simulated telemetry data from 5 industrial machines across two factory halls in real time. Built with Docker Compose, Python, Apache Kafka (KRaft mode), and Grafana.

## How to Run

1. Start all containers:
   ```bash
   docker compose up -d