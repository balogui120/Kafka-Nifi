# MediCitas — Pipeline en tiempo real (Kafka + NiFi + MinIO)

Proyecto individual: sistema de citas médicas que genera eventos en tiempo real, los transporta con **Kafka**, los ingiere con **NiFi** y los almacena en **MinIO (S3)**.

## Estructura

- `docker-compose.yml` — Infra completa (Kafka, Kafka UI, MinIO, NiFi).
- `producer_citas.py` — Productor Kafka que genera datos falsos de citas.
- `requirements.txt` — Dependencia Python (`confluent-kafka`).
- `nifi_flow_citas.json` — Flujo NiFi exportado (importable).
- `ejemplos/` — JSON de ejemplo por cada topic.
- `GUIA_TUTORIAL.md` — Tutorial detallado (conceptos + paso a paso + explicación de cada pieza).
- `PRESENTACION_GUION.md` — Guion para Google Slides (5-10 min).
- `EVIDENCIAS_CHECKLIST.md` — Lista de capturas para el documento de evidencias.

## Arranque rápido

```bash
# 1) Levantar infraestructura
docker compose up -d

# 2) Crear topics
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-creadas --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-estado --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-notificaciones --partitions 3 --replication-factor 1

# 3) Producer
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python scripts/producer_citas.py
```

- Kafka UI: http://localhost:8080
- NiFi: https://localhost:8443/nifi (admin / adminpassword123)
- MinIO consola: http://localhost:9001 (admin / password123)

> Para el detalle completo, ver `GUIA_TUTORIAL.md`.
