import argparse
import json
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

try:
    from confluent_kafka import Producer
except ImportError:
    Producer = None

TOPIC_CITAS = "citas-creadas"
TOPIC_ESTADOS = "citas-estado"
TOPIC_NOTIFICACIONES = "citas-notificaciones"

ESPECIALIDADES = [
    "Medicina General",
    "Pediatria",
    "Traumatologia",
    "Dermatologia",
    "Cardiologia",
    "Ginecologia",
]

MEDICOS = {
    "Medicina General": ["Dra. Laura Perez", "Dr. Miguel Santos"],
    "Pediatria": ["Dra. Ana Ruiz", "Dr. Pablo Molina"],
    "Traumatologia": ["Dr. Javier Ortega", "Dra. Irene Vega"],
    "Dermatologia": ["Dra. Carmen Soto", "Dr. Raul Navarro"],
    "Cardiologia": ["Dr. Andres Gil", "Dra. Marta Leon"],
    "Ginecologia": ["Dra. Elena Diaz", "Dra. Patricia Mora"],
}

CENTROS = ["Centro Norte", "Centro Sur", "Centro Este"]
CANALES_CITA = ["web", "telefono", "app"]
CANALES_NOTIF = ["sms", "email", "push"]
MOTIVOS_CANCELACION = [
    "Paciente solicito cambio",
    "Medico no disponible",
    "Error en la reserva",
]

NOMBRES = [
    "Lucia Garcia",
    "Carlos Martinez",
    "Maria Lopez",
    "Daniel Sanchez",
    "Sofia Rodriguez",
    "Hugo Fernandez",
    "Paula Gomez",
    "Adrian Martin",
    "Valeria Torres",
    "Diego Ramos",
    "Noa Herrera",
    "Alejandro Jimenez",
]

running = True
contador_citas = 0


def manejar_senal(signum, frame):
    global running
    running = False


def ahora_iso():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def entrega(err, msg):
    if err:
        print(f"[ERROR] Entrega fallida: {err}")
    else:
        print(
            f"[OK] topic={msg.topic()} particion={msg.partition()} "
            f"offset={msg.offset()} key={msg.key().decode('utf-8')}"
        )


def publicar(producer, topic, key, evento, dry_run):
    payload = json.dumps(evento, ensure_ascii=False)
    if dry_run:
        print(f"[DRY-RUN] {topic} | {key} | {payload}")
        return
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=payload.encode("utf-8"),
        callback=entrega,
    )
    producer.poll(0)


def construir_cita():
    global contador_citas
    contador_citas += 1
    especialidad = random.choice(ESPECIALIDADES)
    medico = random.choice(MEDICOS[especialidad])
    cita_dt = datetime.now(timezone.utc) + timedelta(
        days=random.randint(0, 14),
        hours=random.randint(8, 18),
        minutes=random.choice([0, 15, 30, 45]),
    )
    appointment_id = f"CITA-{contador_citas:05d}"
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "cita_creada",
        "appointment_id": appointment_id,
        "patient_id": f"PAC-{random.randint(1000, 9999)}",
        "patient_name": random.choice(NOMBRES),
        "doctor_id": f"DOC-{random.randint(100, 999)}",
        "doctor_name": medico,
        "specialty": especialidad,
        "center": random.choice(CENTROS),
        "appointment_time": cita_dt.isoformat().replace("+00:00", "Z"),
        "channel": random.choice(CANALES_CITA),
        "created_at": ahora_iso(),
    }


def construir_cambio_estado(appointment_id, previous_status, new_status, reason):
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "cambio_estado",
        "appointment_id": appointment_id,
        "previous_status": previous_status,
        "new_status": new_status,
        "reason": reason,
        "changed_by": random.choice(["sistema", "recepcion", "doctor"]),
        "changed_at": ahora_iso(),
    }


def construir_notificacion(appointment_id, patient_id):
    fallida = random.random() < 0.15
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "notificacion",
        "appointment_id": appointment_id,
        "patient_id": patient_id,
        "notification_type": random.choice(["RECORDATORIO", "CONFIRMACION"]),
        "channel": random.choice(CANALES_NOTIF),
        "delivery_status": "FALLIDA" if fallida else "ENVIADA",
        "sent_at": ahora_iso(),
    }


def simular_ciclo_vida(producer, cita, dry_run):
    appointment_id = cita["appointment_id"]
    patient_id = cita["patient_id"]

    publicar(producer, TOPIC_CITAS, appointment_id, cita, dry_run)

    estado_actual = "PENDIENTE"
    flujo = ["CONFIRMADA"]
    desenlace = random.choices(
        ["COMPLETADA", "CANCELADA", "NO_ASISTIO", "EN_SALA"],
        weights=[60, 15, 10, 15],
        k=1,
    )[0]
    if desenlace == "EN_SALA":
        flujo.extend(["EN_SALA", "COMPLETADA"])
    else:
        flujo.append(desenlace)

    for nuevo_estado in flujo:
        if not running:
            break
        time.sleep(random.uniform(0.2, 0.8))
        motivo = ""
        if nuevo_estado == "CANCELADA":
            motivo = random.choice(MOTIVOS_CANCELACION)
        elif nuevo_estado == "NO_ASISTIO":
            motivo = "Paciente no se presento"
        evento_estado = construir_cambio_estado(
            appointment_id, estado_actual, nuevo_estado, motivo
        )
        publicar(producer, TOPIC_ESTADOS, appointment_id, evento_estado, dry_run)
        estado_actual = nuevo_estado

    if running:
        time.sleep(random.uniform(0.1, 0.4))
        notificacion = construir_notificacion(appointment_id, patient_id)
        publicar(producer, TOPIC_NOTIFICACIONES, appointment_id, notificacion, dry_run)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Productor Kafka que genera citas medicas falsas"
    )
    parser.add_argument(
        "--bootstrap",
        default="localhost:9092",
        help="Servidor(es) Kafka bootstrap (default: localhost:9092)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Segundos entre citas generadas (default: 2.0)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Imprime eventos sin enviarlos a Kafka",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    signal.signal(signal.SIGINT, manejar_senal)
    signal.signal(signal.SIGTERM, manejar_senal)

    producer = None
    if not args.dry_run:
        if Producer is None:
            raise SystemExit(
                "Falta la dependencia confluent-kafka. Instala con: pip install -r requirements.txt"
            )
        conf = {
            "bootstrap.servers": args.bootstrap,
            "client.id": "producer-citas-medicas",
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
        }
        producer = Producer(conf)

    print("Iniciando productor de citas medicas (Ctrl+C para detener)...")
    print(f"Bootstrap: {args.bootstrap} | Intervalo: {args.interval}s | dry-run: {args.dry_run}")
    print(f"Topics: {TOPIC_CITAS}, {TOPIC_ESTADOS}, {TOPIC_NOTIFICACIONES}")

    while running:
        cita = construir_cita()
        simular_ciclo_vida(producer, cita, args.dry_run)
        if producer is not None:
            producer.poll(0)
        espera = 0.0
        while running and espera < args.interval:
            time.sleep(0.2)
            espera += 0.2

    if producer is not None:
        pendientes = producer.flush(10)
        print(f"Productor detenido. Mensajes pendientes sin confirmar: {pendientes}")
    else:
        print("Productor detenido (dry-run).")


if __name__ == "__main__":
    main()
