import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

SALAS = ["Sala_Servidores_A", "Sala_Servidores_B", "Lab_Computacion_1"]
ZONAS = ["pasillo_frio", "pasillo_caliente"]

def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR KAFKA] Fallo al entregar mensaje: {err}")

def generar_evento(sensor_idx: int, mode: str, paso: int) -> dict:
    sensor_id = f"SRV-SENS-{sensor_idx:03d}"
    sala = SALAS[sensor_idx % len(SALAS)]
    rack = f"Rack_{(sensor_idx % 10) + 1:02d}"
    zona = ZONAS[sensor_idx % 2]

    # Temperatura base según zona térmica
    base_temp = 20.5 if zona == "pasillo_frio" else 24.5
    temp = round(random.gauss(base_temp, 0.8), 2)
    humedad = round(random.gauss(45.0, 3.0), 2)
    carga_cpu = round(random.uniform(35.0, 75.0), 2)

    es_anomalia = False
    tipo_anomalia = "NORMAL"

    # Inyección controlada de anomalías
    if mode in ("anomaly", "stress"):
        roll = random.random()
        if roll < 0.04:  # 4% picos súbitos de temperatura
            temp = round(random.uniform(31.5, 38.0), 2)
            carga_cpu = round(random.uniform(90.0, 99.9), 2)
            es_anomalia = True
            tipo_anomalia = "PICO_SUBITO"
        elif roll < 0.07:  # 3% deriva térmica gradual
            temp = round(base_temp + min(10.0, paso * 0.15), 2)
            if temp > 28.0:
                es_anomalia = True
                tipo_anomalia = "DERIVA_TERMICA"

    punto_rocio = round(temp - ((100.0 - humedad) / 5.0), 2)

    payload = {
        "event_id": str(uuid.uuid4()),
        "sensor_id": sensor_id,
        "sala": sala,
        "rack": rack,
        "zona_termica": zona,
        "timestamp_gen": datetime.now(timezone.utc).isoformat(),
        "temperatura_c": temp,
        "humedad_relativa": humedad,
        "punto_rocio_c": punto_rocio,
        "carga_cpu_rack_pct": carga_cpu,
        "es_anomalia_real": es_anomalia,
        "tipo_anomalia_real": tipo_anomalia
    }

    # Inyectar 1% de datos corruptos para probar resiliencia (DLQ)
    if mode in ("anomaly", "stress") and random.random() < 0.01:
        payload["temperatura_c"] = -999.9  # Lectura físicamente imposible

    return payload

def main():
    parser = argparse.ArgumentParser(description="Simulador IoT Big Data")
    parser.add_argument("--sensors", type=int, default=20, help="Cantidad de sensores")
    parser.add_argument("--rate", type=int, default=50, help="Eventos por segundo")
    parser.add_argument("--duration", type=int, default=30, help="Duración en segundos")
    parser.add_argument("--mode", choices=["normal", "anomaly", "stress"], default="anomaly")
    parser.add_argument("--seed", type=int, default=42, help="Semilla reproducible")
    args = parser.parse_args()

    random.seed(args.seed)
    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "acks": "all",
        "linger.ms": 5,
        "batch.size": 32768
    })

    total_objetivo = args.rate * args.duration
    intervalo = 1.0 / args.rate
    enviados = 0
    inicio = time.perf_counter()

    print(f"[SIMULADOR] Iniciando: {args.sensors} sensores | {args.rate} ev/s | {args.duration}s | modo={args.mode}")

    try:
        for paso in range(total_objetivo):
            t0 = time.perf_counter()
            sensor_idx = (paso % args.sensors) + 1
            evento = generar_evento(sensor_idx, args.mode, paso // args.sensors)

            producer.produce(
                topic="telemetria-raw",
                key=evento["sala"].encode("utf-8"),
                value=json.dumps(evento).encode("utf-8"),
                callback=delivery_report
            )
            enviados += 1

            if enviados % 500 == 0:
                producer.poll(0)

            elapsed = time.perf_counter() - t0
            if elapsed < intervalo:
                time.sleep(intervalo - elapsed)

    except KeyboardInterrupt:
        print("\n[SIMULADOR] Detenido manualmente.")
    finally:
        producer.flush()
        duracion_real = time.perf_counter() - inicio
        print(f"[SIMULADOR] Finalizado. Enviados={enviados} en {duracion_real:.2f}s ({enviados/duracion_real:.1f} ev/s)")

if __name__ == "__main__":
    main()