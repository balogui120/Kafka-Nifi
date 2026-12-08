# Checklist de evidencias (para el Google Doc)

Usa esta lista para capturar pantallas y demostrar que el flujo kafka → NiFi → MinIO funciona. Añade un pie breve en cada captura (qué se ve y por qué es correcto).

## 1. Infraestructura levantada
- [ ] `docker compose ps` mostrando los 4 servicios en ejecución (kafka, kafka-ui, minio, nifi).
- [ ] (Opcional) `docker logs --tail 20 minio-init` mostrando "Bucket medicitas-raw listo".

## 2. Kafka (topics creados)
- [ ] Salida de `kafka-topics.sh --list` con los 3 topics: `citas-creadas`, `citas-estado`, `citas-notificaciones`.
- [ ] Salida de `kafka-topics.sh --describe --topic citas-creadas` (particiones/replicación).

## 3. Producer generando datos (Kafka producer)
- [ ] Terminal con `python producer_citas.py` corriendo y líneas `[OK] topic=... particion=... offset=...`.
- [ ] (Opcional) una ejecución `--dry-run` mostrando el JSON generado.

## 4. Mensajes en Kafka
- [ ] Kafka UI (http://localhost:8080) con los 3 topics y su número de mensajes.
- [ ] Kafka UI mostrando el contenido de un mensaje (JSON) de `citas-creadas`.
- [ ] Kafka UI mostrando un mensaje de `citas-notificaciones` con `delivery_status` FALLIDA o ENVIADA.

## 5. NiFi (flujo)
- [ ] Canvas completo del flujo con las 3 ramas visibles.
- [ ] Controller Services habilitados (Kafka3ConnectionService, AWSCredentials MinIO, JsonTreeReader, JsonRecordSetWriter).
- [ ] Configuración de un `ConsumeKafka` (topic + group id).
- [ ] Configuración de `UpdateRecord` mostrando la propiedad `/ingested_at`.
- [ ] Configuración de `RouteOnAttribute` mostrando la regla `alerta_fallida`.
- [ ] Configuración de un `PutS3Object` (bucket, endpoint, path-style).
- [ ] Contadores de procesadores con datos procesados (sin acumulación de errores).

## 6. MinIO / S3 (destino)
- [ ] Consola MinIO (http://localhost:9001) con el bucket `medicitas-raw`.
- [ ] Carpetas dentro del bucket (`cita_creada/`, `cambio_estado/`, `notificacion/ok/`, `notificacion/alertas/`).
- [ ] Un objeto JSON descargado/abierto mostrando los campos originales + `ingested_at` + `source_topic`.
- [ ] Un ejemplo en `notificacion/alertas/` con `delivery_status: "FALLIDA"`.

## 7. Verificación extremo a extremo
- [ ] Comparativa: nº de mensajes en topics (Kafka UI) vs nº de objetos en MinIO (aprox. coherente).
- [ ] (Opcional) consulta por consola:
  - `kafka-console-consumer` mostrando un evento.
  - listado de objetos con `mc ls local/medicitas-raw --recursive | head`.

## 8. Nota de problemas encontrados (breve)
- [ ] 2-3 frases: p. ej. "ajustar endpoint de MinIO y path-style access en PutS3Object; usar kafka:19092 como bootstrap interno".
