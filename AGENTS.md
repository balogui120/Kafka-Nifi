# AGENTS.md (Kafka+Nifi / MediCitas)

## Qué es este directorio
- Entregable de práctica (pipeline en tiempo real): `producer_citas.py` (Kafka producer) -> Kafka -> NiFi (`nifi_flow_citas.json`) -> MinIO/S3. No es una app con build/test suite.
- Docs de entrega (mantener coherentes con el código): `README.md`, `GUIA_TUTORIAL.md`, `PRESENTACION_GUION.md`, `EVIDENCIAS_CHECKLIST.md`, `ejemplos/*.json`. `Diseña un sistema de datos en tiempo real con Kafka + NiFi.odt` es el enunciado: no editar.

## Comandos (verificados)
- Levantar infra: `docker compose up -d` (servicios: `kafka`, `kafka-ui`, `minio`+`minio-init`, `nifi`; red `medicitas`).
- Crear topics (no se auto-crean; hacer tras levantar Kafka):
  - `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-creadas --partitions 3 --replication-factor 1`
  - `... --topic citas-estado ...` / `... --topic citas-notificaciones ...`
- Producer (única dep. `confluent-kafka`): `python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt && python producer_citas.py`
- Smoke-check sin Kafka: `python3 -m py_compile producer_citas.py && python3 producer_citas.py --dry-run --interval 0 | head` (el modo dry-run buclea; cortar con `head`/Ctrl+C).
- No hay lint/typecheck/tests/CI configurados.

## Wiring que suele romperse
- Dos bootstraps distintos (intencional): desde el host el producer usa `localhost:9092` (default `--bootstrap`); desde contenedores (NiFi/Kafka UI) se usa `kafka:19092` (ver `docker-compose.yml`).
- Topics/clave fijos y acoplados: `citas-creadas`, `citas-estado`, `citas-notificaciones`, key=`appointment_id` (definidos en `producer_citas.py` y en `nifi_flow_citas.json`). Si cambias nombres/esquema, actualiza producer + flow NiFi + `ejemplos/` + docs.
- MinIO: bucket `medicitas-raw` lo crea `minio-init`. Consola http://localhost:9001 / API :9000 (admin/password123). NiFi https://localhost:8443/nifi (admin/adminpassword123). Kafka UI http://localhost:8080.

## Flujo NiFi (`nifi_flow_citas.json`)
- Export NiFi 2.6 (JSON `flowContents`): 3 ramas (una por topic) → `ConsumeKafka` → `UpdateRecord` (añade `ingested_at`/`source_topic`) → `EvaluateJsonPath` → `UpdateAttribute` (ruta S3) → `PutS3Object`; rama notificaciones enruta `delivery_status=FALLIDA` a `.../alertas/` vía `RouteOnAttribute`.
- Controller services: `Kafka3ConnectionService` (`kafka:19092`), `AWSCredentialsProvider` MinIO, `JsonTreeReader`/`JsonRecordSetWriter`. Se importan **DISABLED**: hay que habilitarlos y confirmar la Secret Key de MinIO en la UI antes de arrancar.
- `PutS3Object` requiere `Endpoint Override URL=http://minio:9000` y `Use Path Style Access=true` para MinIO. Errores se derivan a `PutFile` (`/opt/nifi/nifi-current/errores`).
- Editar el JSON a mano es frágil (IDs/refs internas); para cambios estructurales preferir editar en NiFi y re-exportar, o regenerar con script cuidando IDs/conexiones.

## Convenciones
- Mantener contenido en español y coherente con el enunciado (3 tipos de evento, producer = generador de datos falsos). No introducir dependencias pesadas; el producer solo usa stdlib + `confluent-kafka`.
