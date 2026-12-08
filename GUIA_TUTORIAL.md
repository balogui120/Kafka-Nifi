# Guía tutorial detallada — MediCitas (Kafka + NiFi + MinIO)

Esta guía explica **qué se ha construido, por qué y cómo funciona** el proyecto de citas médicas en tiempo real. Está escrita para que puedas entenderlo y defenderlo en clase aunque estés empezando.

---

## 1. ¿Qué problema resuelve este proyecto?

Una clínica ("MediCitas") recibe muchas acciones a lo largo del día: pacientes que reservan citas, citas que cambian de estado, notificaciones que se envían… Todo eso son **eventos** (cosas que pasan en un momento concreto).

En lugar de guardar cada cosa "a mano" en una sola tabla, montamos un **pipeline de datos en tiempo real**:

1. Un programa genera eventos de citas (simula lo que haría la app/web de la clínica).
2. Esos eventos se envían a **Kafka** (un "buzón" de eventos en tiempo real).
3. **NiFi** los recoge de Kafka, los revisa/transforma y los guarda.
4. El destino final es **MinIO** (un almacenamiento tipo S3, como el de Amazon, pero en tu ordenador).

**Idea clave:** cada sistema hace una sola cosa bien. Kafka transporta, NiFi mueve/transforma, MinIO almacena.

---

## 2. Conceptos básicos (con analogía)

| Concepto | Qué es | Analogía |
|---|---|---|
| **Evento** | Un registro de "algo que pasó" (con datos y hora) | Un ticket: "la cita CITA-00001 se confirmó a las 10:01" |
| **JSON** | Formato de texto para representar datos | Una ficha con campos: `nombre: ..., estado: ...` |
| **Producer (productor)** | Programa que CREA eventos y los envía | La persona que echa cartas al buzón |
| **Kafka** | Sistema que recibe, guarda temporalmente y reparte eventos | La oficina de correos / un tablón de anuncios |
| **Topic** | Un "canal" o categoría dentro de Kafka | Una bandeja etiquetada: "citas nuevas", "cambios de estado" |
| **Partición** | División interna de un topic para paralelizar | Varias ventanillas de la misma bandeja |
| **Key (clave)** | Identificador que acompaña al mensaje (aquí `appointment_id`) | El número de expediente: garantiza que los eventos de la misma cita van en orden |
| **Offset** | Número de posición de un mensaje dentro de una partición | El número de turno |
| **Consumer (consumidor)** | Programa que LEE eventos de Kafka | Quien recoge cartas de una bandeja |
| **Consumer group** | Grupo de consumidores que se reparten el trabajo | Un equipo que se reparte las bandejas |
| **NiFi** | Herramienta visual para mover y transformar datos | Una cinta transportadora con estaciones |
| **FlowFile** | El "paquete" que viaja por NiFi (contenido + atributos) | Un sobre que va por la cinta |
| **Processor** | Una pieza de NiFi que hace una acción concreta | Una estación de la cinta ("leer", "filtrar", "guardar") |
| **Controller Service** | Configuración compartida que usan varios procesadores | Una toma de corriente/config común (ej. credenciales) |
| **MinIO / S3** | Almacenamiento de objetos (archivos) en "buckets" | Un archivador en la nube con carpetas |
| **Bucket** | Contenedor de objetos en S3/MinIO | Un cajón del archivador |

---

## 3. Arquitectura del proyecto

```text
+-------------------+        +-----------------------------+        +---------------------------+        +-----------------------+
|  producer_citas   |  --->  |           KAFKA             |  --->  |           NiFi            |  --->  |    MinIO (S3)         |
|  (Python)         |        |  topic: citas-creadas       |        |  ConsumeKafka             |        |  bucket: medicitas-raw|
| genera datos      |        |  topic: citas-estado        |        |  UpdateRecord (+ingested) |        |  citas_creadas/...    |
| falsos y los      |        |  topic: citas-notificaciones|        |  EvaluateJsonPath         |        |  cambio_estado/...    |
| envia como        |        |                             |        |  UpdateAttribute (ruta)   |        |  notificacion/ok/...  |
| Kafka producer    |        |  (kafka-ui para verlos)     |        |  RouteOnAttribute (alerta)|        |  notificacion/alertas/|
+-------------------+        +-----------------------------+        |  PutS3Object              |        +-----------------------+
                                                                    +---------------------------+
```

**Resumen en una frase:** el producer inventa citas realistas y las publica en Kafka; NiFi las consume, les añade una marca de tiempo de ingesta, extrae campos, decide la ruta y las guarda como ficheros JSON en MinIO.

---

## 4. Modelo de negocio: MediCitas

**Negocio:** clínica con reserva de citas por web, teléfono y app.

**Por qué genera eventos frecuentes:** cada reserva, cambio de estado y notificación es un evento; en una clínica real ocurren constantemente.

**Tipos de evento (3, uno por topic):**

1. **`cita_creada`** (topic `citas-creadas`): se reserva una cita.
2. **`cambio_estado`** (topic `citas-estado`): la cita pasa por estados (PENDIENTE → CONFIRMADA → EN_SALA/COMPLETADA/CANCELADA/NO_ASISTIO).
3. **`notificacion`** (topic `citas-notificaciones`): se envía un recordatorio/confirmación (puede salir ENVIADA o FALLIDA).

### 4.1 Esquema JSON de cada evento

**Topic `citas-creadas`** (`ejemplos/cita_creada.json`):
```json
{
  "event_id": "uuid",
  "event_type": "cita_creada",
  "appointment_id": "CITA-00001",
  "patient_id": "PAC-4821",
  "patient_name": "Lucia Garcia",
  "doctor_id": "DOC-214",
  "doctor_name": "Dra. Laura Perez",
  "specialty": "Medicina General",
  "center": "Centro Norte",
  "appointment_time": "2026-05-20T09:30:00Z",
  "channel": "web",
  "created_at": "2026-05-14T10:00:00Z"
}
```

**Topic `citas-estado`** (`ejemplos/cambio_estado.json`):
```json
{
  "event_id": "uuid",
  "event_type": "cambio_estado",
  "appointment_id": "CITA-00001",
  "previous_status": "PENDIENTE",
  "new_status": "CONFIRMADA",
  "reason": "",
  "changed_by": "sistema",
  "changed_at": "2026-05-14T10:01:10Z"
}
```

**Topic `citas-notificaciones`** (`ejemplos/notificacion.json`):
```json
{
  "event_id": "uuid",
  "event_type": "notificacion",
  "appointment_id": "CITA-00001",
  "patient_id": "PAC-4821",
  "notification_type": "RECORDATORIO",
  "channel": "sms",
  "delivery_status": "ENVIADA",
  "sent_at": "2026-05-14T10:01:15Z"
}
```

**Clave Kafka (key):** `appointment_id`. Así todos los eventos de la misma cita van a la misma partición y mantienen el orden.

---

## 5. Infraestructura (docker-compose)

Archivo: `docker-compose.yml`. Levanta todo con un solo comando.

Servicios:
- **kafka** (puerto 9092): broker Kafka en modo KRaft (1 nodo, simple para aprender). Escucha en `localhost:9092` para tu PC y en `kafka:19092` para los otros contenedores.
- **kafka-ui** (puerto 8080): interfaz web para ver topics y mensajes.
- **minio** (9000 API, 9001 consola): almacenamiento S3 local. Usuario `admin`, contraseña `password123`.
- **minio-init**: contenedor auxiliar que crea el bucket `medicitas-raw` automáticamente.
- **nifi** (8443 HTTPS): herramienta de ingesta/transformación. Usuario `admin`, contraseña `adminpassword123`.

Todos están en la red docker `medicitas`, por eso NiFi se conecta a Kafka usando `kafka:19092` y a MinIO usando `http://minio:9000` (nombres de servicio, no localhost).

---

## 6. El productor (`producer_citas.py`) — explicado bloque a bloque

Es un **Kafka producer**: genera datos falsos y los envía a Kafka.

### 6.1 Dependencia
- `confluent-kafka`: librería oficial de Python para hablar con Kafka.

### 6.2 Configuración del producer
```python
conf = {
    "bootstrap.servers": args.bootstrap,  # a qué Kafka conectarse
    "client.id": "producer-citas-medicas",
    "acks": "all",           # confirma cuando el broker ha guardado el mensaje
    "enable.idempotence": True,  # evita duplicados si hay reintentos
    "retries": 5,
}
producer = Producer(conf)
```
- `acks=all` + `idempotence=True`: configuración segura (no perder/duplicar mensajes).

### 6.3 Generación de datos falsos
- Listas fijas de nombres, médicos, especialidades, centros y canales.
- `construir_cita()`: crea una cita con ID incremental (`CITA-00001`...), paciente/doctor aleatorios, fecha futura y marca de tiempo actual.
- `simular_ciclo_vida()`: para cada cita emite (1) el evento de creación, (2) varios cambios de estado coherentes (PENDIENTE→CONFIRMADA→COMPLETADA/CANCELADA/NO_ASISTIO), (3) una notificación (15% FALLIDA).
- `uuid4()` para `event_id`: identificador único por evento.

### 6.4 Envío a Kafka
```python
producer.produce(topic=topic, key=key.encode("utf-8"), value=payload.encode("utf-8"), callback=entrega)
producer.poll(0)   # atiende callbacks de entrega
```
- `topic`: a qué canal va.
- `key`: `appointment_id` (ordena por cita).
- `value`: el JSON en bytes.
- `callback entrega`: imprime si Kafka confirmó la recepción (topic, partición, offset) → te sirve como evidencia.

### 6.5 Bucle y parada limpia
- Bucle `while running` que genera una cita cada `--interval` segundos (2 por defecto).
- Captura `Ctrl+C` (SIGINT/SIGTERM) y hace `producer.flush()` para no perder mensajes pendientes.

### 6.6 Modos de ejecución
```bash
python producer_citas.py --dry-run          # muestra eventos sin enviar (para probar)
python producer_citas.py                     # envía a localhost:9092
python producer_citas.py --interval 1        # una cita por segundo
python producer_citas.py --bootstrap kafka:19092
```

---

## 7. Pipeline en NiFi — explicado procesador a procesador

El flujo está en `nifi_flow_citas.json` (plantilla importable). Hay **3 ramas**, una por topic. Las dos primeras son iguales; la tercera añade un "if" para alertas.

### 7.1 Visión general de una rama

`ConsumeKafka` → `UpdateRecord` → `EvaluateJsonPath` → `UpdateAttribute` → (`RouteOnAttribute`) → `PutS3Object` → MinIO

Los errores (`failure`) se envían a `PutFile - Errores`.

### 7.2 Procesadores (qué hace cada uno)

#### A) `ConsumeKafka - <topic>` (ConsumeKafka)
- **Qué hace:** se conecta a Kafka y lee mensajes del topic.
- **Config clave:** `Kafka Connection Service` (apunta a `kafka:19092`), `Topics` (el topic), `Group ID` (grupo consumidor), `Offset Reset = earliest` (si es la primera vez, lee desde el principio).
- **Sale:** un FlowFile por cada mensaje, con el JSON como contenido.

#### B) `UpdateRecord - <rama>` (UpdateRecord) — EXTRA (transformación sin código)
- **Qué hace:** modifica el JSON añadiendo campos, sin programar.
- **Qué añade:**
  - `/ingested_at` = fecha/hora actual (cuándo lo ingirió NiFi). Cumple "transformar el JSON / añadir columnas".
  - `/source_topic` = nombre del topic de origen.
- **Cómo:** usa un `JsonTreeReader` (para entender el JSON de entrada) y un `JsonRecordSetWriter` (para escribir el JSON de salida). Estrategia `literal-value`.
- **Sale:** el mismo JSON pero con 2 campos nuevos.

#### C) `EvaluateJsonPath - <rama>` (EvaluateJsonPath) — EXTRA
- **Qué hace:** "abre" el JSON y extrae valores a **atributos** del FlowFile (metadatos).
- **Extrae:** `appointment_id`, `event_type`, `delivery_status`.
- **Para qué:** así los siguientes procesadores pueden usar esos valores (p. ej. para construir el nombre del archivo o decidir una ruta) sin volver a leer el JSON.
- **Destino:** `flowfile-attribute`.

#### D) `UpdateAttribute - ruta S3 <rama>` (UpdateAttribute) — EXTRA
- **Qué hace:** crea atributos nuevos con la ruta/nombre donde se guardará en S3.
- **Crea:**
  - `s3.folder` = `${event_type}` (carpeta por tipo de evento)
  - `s3.filename` = `${appointment_id}_${kafka.offset}.json` (nombre único)
- **Para qué:** separar los objetos por tipo y evitar sobrescribirlos.

#### E) `RouteOnAttribute - alertas notificaciones` (RouteOnAttribute) — EXTRA (el "if")
- **Solo en la rama de notificaciones.**
- **Qué hace:** mira el atributo `delivery_status` y decide por dónde sigue el FlowFile.
- **Regla:** si `delivery_status = FALLIDA` → relación `alerta_fallida` (va a carpeta de alertas). Si no → `unmatched` (va a carpeta ok).
- **Para qué:** detectar notificaciones fallidas automáticamente. Es un ejemplo sencillo de lógica de negocio en el flujo.

#### F) `PutS3Object - <rama>` (PutS3Object)
- **Qué hace:** sube el FlowFile como un objeto al bucket S3 (MinIO).
- **Config clave:**
  - `Bucket`: `medicitas-raw`
  - `Object Key` (ruta): p. ej. `${s3.folder}/${now():format('yyyy/MM/dd')}/${s3.filename}` (o `.../ok/...` y `.../alertas/...` en notificaciones)
  - `Endpoint Override URL`: `http://minio:9000` (MinIO local, no AWS real)
  - `Use Path Style Access`: `true` (necesario para MinIO)
  - `AWS Credentials Provider service`: el servicio con user/pass de MinIO
- **Resultado:** el JSON queda guardado en MinIO.

#### G) `PutFile - Errores` (PutFile)
- **Qué hace:** si algo falla (JSON inválido, S3 no disponible...), guarda el FlowFile en `/opt/nifi/nifi-current/errores` para poder revisarlo.
- **Para qué:** no perder datos y poder depurar.

### 7.3 Controller Services (config compartida)

| Servicio | Para qué |
|---|---|
| `Kafka3ConnectionService` | Dice a NiFi dónde está Kafka (`kafka:19092`) |
| `AWSCredentialsProviderControllerService` | Usuario/contraseña de MinIO (`admin` / `password123`) |
| `JsonTreeReader` | Lee JSON (infiere esquema) para UpdateRecord |
| `JsonRecordSetWriter` | Escribe JSON de salida para UpdateRecord |

> Los controller services vienen DESHABILITADOS en la plantilla; hay que habilitarlos y poner la contraseña de MinIO al importarlos (paso en el apartado 9).

### 7.4 ¿Por qué estos extras y no otros?
- `RouteOnAttribute`: fácil de entender (un "if" visual) y útil (separa fallidas).
- `EvaluateJsonPath`: muy visual, muestra cómo "leer" un JSON.
- `UpdateRecord` + `UpdateAttribute`: muestran transformación real (añadir campo + construir ruta) sin escribir código.
- Se evitó `ExecuteScript`/código complejo para que sea fácil de defender.

---

## 8. Puesta en marcha paso a paso

### Requisitos
- Docker y Docker Compose instalados.
- Python 3.10+.

### Paso 1 — Levantar la infraestructura
```bash
cd "/home/brenda/BigData Aplicado/Kafka+Nifi"
docker compose up -d
docker compose ps
```
Espera a que NiFi esté listo (puede tardar 1-2 minutos). Comprueba:
```bash
docker logs --tail 20 nifi
```

### Paso 2 — Crear los topics de Kafka
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-creadas --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-estado --partitions 3 --replication-factor 1
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic citas-notificaciones --partitions 3 --replication-factor 1

# Verificar
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic citas-creadas
```

### Paso 3 — Preparar Python e instalar dependencia
```bash
cd "/home/brenda/BigData Aplicado/Kafka+Nifi"
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Paso 4 — Probar el producer en modo simulación
```bash
python producer_citas.py --dry-run --interval 1
```
Verás los JSON por pantalla sin enviar a Kafka. Pulsa Ctrl+C para parar.

### Paso 5 — Enviar datos reales a Kafka
```bash
python producer_citas.py
```
Deberías ver líneas `[OK] topic=... particion=... offset=...`. Déjalo corriendo.

### Paso 6 — Comprobar que llegan a Kafka
- Abre Kafka UI: http://localhost:8080 → Topics → ver mensajes.
- O por consola:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic citas-creadas --from-beginning --max-messages 5
```

### Paso 7 — Configurar NiFi
1. Abre https://localhost:8443/nifi (acepta el certificado). Login: `admin` / `adminpassword123`.
2. Sube la plantilla `nifi_flow_citas.json` (menú Process Group → Upload / arrastrar el JSON como flow definition, o usar "Upload" en el canvas de process group). *En NiFi 2.x: click derecho en canvas/Process Group -> "Upload Process Group" / importar flow definition JSON.*
3. Habilita los **Controller Services** (icono de engranaje del Process Group -> Controller Services): habilita `Kafka3ConnectionService`, `AWSCredentials - MinIO` (revisa que Access Key=`admin`, Secret Key=`password123`), `JsonTreeReader`, `JsonRecordSetWriter`.
4. Verifica que los procesadores `PutS3Object` apuntan al bucket `medicitas-raw` y endpoint `http://minio:9000`.
5. Selecciona todos los procesadores y pulsa **Start** (play).

### Paso 8 — Verificar en MinIO
1. Abre http://localhost:9001 (admin / password123).
2. Entra al bucket `medicitas-raw`.
3. Verás carpetas `cita_creada/`, `cambio_estado/`, `notificacion/ok/` y `notificacion/alertas/` con ficheros `.json`.

### Paso 9 — Verificar extremo a extremo
- Cuenta mensajes producidos (los `[OK]` del producer).
- En NiFi, mira los contadores de "Out" en cada procesador.
- En MinIO, cuenta objetos. Deben cuadrar (aprox.) con los mensajes enviados.
- Descarga un JSON de MinIO y comprueba que tiene los campos originales + `ingested_at` + `source_topic`.

---

## 9. Problemas típicos y solución

| Problema | Causa probable | Solución |
|---|---|---|
| Producer: `NoBrokersAvailable` / no conecta | Kafka no está levantado o puerto mal | `docker compose ps`; usa `--bootstrap localhost:9092` |
| Topics no aparecen | No se crearon | Ejecutar los comandos `kafka-topics.sh --create` del paso 2 |
| NiFi no abre | Aún arrancando (tarda 1-2 min) | Esperar y mirar `docker logs nifi` |
| NiFi no consume de Kafka | Controller service Kafka deshabilitado o bootstrap mal | Habilitar `Kafka3ConnectionService`; bootstrap debe ser `kafka:19092` (nombre docker) |
| PutS3Object da error de credenciales | Secret Key vacía / servicio deshabilitado | Editar `AWSCredentials - MinIO` (admin/password123) y habilitar |
| PutS3Object error de conexión | Endpoint o path-style mal | Endpoint `http://minio:9000`, `Use Path Style Access = true` |
| No aparecen objetos en MinIO | Flujo parado / relaciones mal conectadas | Start a todos los procesadores; revisar cola `failure` |
| Objetos en "alertas" | Es normal: ~15% notificaciones FALLIDA | Es la demostración del `RouteOnAttribute` |
| `confluent_kafka` no instala | Falta librería sistema | `pip install confluent-kafka` (wheel binario); en Debian/Ubuntu a veces `librdkafka-dev` |

---

## 10. Cómo explicarlo en clase (resumen corto)

1. **Negocio:** clínica que gestiona citas → 3 eventos: cita creada, cambio de estado, notificación.
2. **Kafka:** 3 topics, uno por evento; el producer Python genera datos falsos y los publica.
3. **NiFi:** consume de Kafka, añade `ingested_at` (UpdateRecord), extrae campos (EvaluateJsonPath), monta la ruta (UpdateAttribute), enruta alertas si la notificación falló (RouteOnAttribute) y guarda en MinIO (PutS3Object).
4. **Destino:** MinIO (S3) con JSON organizados por tipo/fecha; las fallidas separadas en `alertas/`.
5. **Valor:** pipeline en tiempo real, desacoplado (cada pieza independiente), trazable y fácil de ampliar.
