# Guion de presentación — MediCitas (5-10 min)

Trabajo individual. Base para Google Slides.

## Diapositiva 1 — Título
- **MediCitas: sistema de datos en tiempo real con Kafka + NiFi**
- Nombre, asignatura, fecha.
- Una frase: "Pipeline que captura eventos de una clínica en tiempo real y los almacena en S3 (MinIO)".

## Diapositiva 2 — El negocio
- Clínica que gestiona citas por web, teléfono y app.
- Problema: ocurren muchos eventos continuamente (reservas, cambios de estado, notificaciones).
- Objetivo: capturarlos en tiempo real, de forma ordenada y fiable.

## Diapositiva 3 — Por qué es Big Data / tiempo real
- Eventos frecuentes (cada pocos segundos), varios tipos, varios actores.
- Necesidad de desacoplar: quien genera el evento no depende de quien lo almacena.
- Arquitectura orientada a eventos.

## Diapositiva 4 — Arquitectura (diagrama)
- Diagrama: `producer_citas.py -> Kafka (3 topics) -> NiFi -> MinIO (S3)`.
- Mencionar Kafka UI (observabilidad) y MinIO (S3 local).

## Diapositiva 5 — Diseño de eventos (Kafka)
- 3 topics = 3 tipos de evento:
  - `citas-creadas`: se reserva una cita.
  - `citas-estado`: cambia el estado (confirmada, en sala, completada, cancelada, no asistió).
  - `citas-notificaciones`: recordatorio/confirmación enviada o fallida.
- Key = `appointment_id` (mantiene el orden por cita).
- Mostrar un JSON de ejemplo (el de `ejemplos/cita_creada.json`).

## Diapositiva 6 — Producer (generación de datos falsos)
- Script Python `producer_citas.py` usando `confluent_kafka`.
- Genera datos realistas (pacientes, médicos, especialidades, horarios).
- Envía a Kafka cada 2s: crea cita + cambios de estado + notificación.
- Configuración segura: `acks=all`, `idempotence`. Demo: captura del `[OK] topic=... offset=...`.

## Diapositiva 7 — Pipeline NiFi (flujo)
- Captura del canvas con las 3 ramas.
- Procesadores: ConsumeKafka → UpdateRecord (añade `ingested_at`) → EvaluateJsonPath (extrae campos) → UpdateAttribute (monta ruta) → RouteOnAttribute (alerta si FALLIDA) → PutS3Object.
- "Sin código" en la transformación: UpdateRecord.

## Diapositiva 8 — Destino en MinIO (S3)
- Bucket `medicitas-raw` organizado por tipo y fecha.
- Carpeta especial `notificacion/alertas/` para las fallidas (resultado del RouteOnAttribute).
- Mostrar objeto JSON guardado (con los campos nuevos `ingested_at`, `source_topic`).

## Diapositiva 9 — Verificación extremo a extremo
- Kafka UI: topics con mensajes.
- NiFi: contadores de FlowFiles procesados.
- MinIO: objetos almacenados.
- Coherencia: lo producido ≈ lo almacenado.

## Diapositiva 10 — Problemas y soluciones / conclusión
- Problemas típicos: endpoint S3 de MinIO, path-style access, credenciales, bootstrap interno (`kafka:19092`) vs externo (`localhost:9092`).
- Conclusión: pipeline real, desacoplado y extensible. Posibles mejoras (BD relacional, alertas en tiempo real, dashboard).

### Notas para el orador
- Enseña el flujo en vivo: producer corriendo, mensaje en Kafka UI, objeto apareciendo en MinIO.
- Si preguntan por "por qué 1 broker": se eligió 1 nodo KRaft para simplicidad; el diseño de topics/key es el mismo que en un clúster (ya trabajado en la práctica anterior).
