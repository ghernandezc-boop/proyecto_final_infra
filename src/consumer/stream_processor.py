import json
import statistics
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Optional
import psycopg2
from confluent_kafka import Consumer, Producer
from pydantic import BaseModel, Field, ValidationError

class TelemetriaSchema(BaseModel):
    event_id: str
    sensor_id: str
    sala: str
    rack: str
    zona_termica: str
    timestamp_gen: str
    temperatura_c: float = Field(..., ge=-20.0, le=100.0)
    humedad_relativa: float = Field(..., ge=0.0, le=100.0)
    punto_rocio_c: float
    carga_cpu_rack_pct: float = Field(..., ge=0.0, le=100.0)
    es_anomalia_real: bool
    tipo_anomalia_real: Optional[str] = "NORMAL"

def get_db_connection():
    return psycopg2.connect(
        host="127.0.0.1",
        port=5433,
        dbname="telemetria_db",
        user="admin_iot",
        password="utem_bigdata_2026"
    )

def main():
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "grupo-analitica-realtime",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })
    dlq_producer = Producer({"bootstrap.servers": "localhost:9092"})
    consumer.subscribe(["telemetria-raw"])

    conn = get_db_connection()
    cur = conn.cursor()

    ventanas = defaultdict(lambda: deque(maxlen=30))
    procesados = 0
    alertas_count = 0

    print("[STREAM PROCESSOR] Escuchando eventos en 'telemetria-raw' (Ctrl+C para detener)...")

    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR KAFKA] {msg.error()}")
                continue

            raw_str = msg.value().decode("utf-8", errors="replace")

            try:
                data = json.loads(raw_str)
                evento = TelemetriaSchema(**data)
            except (json.JSONDecodeError, ValidationError) as e:
                motivo = str(e).splitlines()[0]
                dlq_producer.produce("telemetria-dlq", value=raw_str.encode("utf-8"))
                dlq_producer.poll(0)
                cur.execute(
                    "INSERT INTO dlq_eventos (motivo_error, payload_crudo) VALUES (%s, %s)",
                    (motivo, raw_str)
                )
                conn.commit()
                consumer.commit(message=msg, asynchronous=False)
                continue

            hist = ventanas[evento.sensor_id]
            if len(hist) >= 5:
                media = statistics.mean(hist)
                std = statistics.stdev(hist) if len(hist) > 1 else 0.1
                std = max(std, 0.25)
                z_score = (evento.temperatura_c - media) / std
            else:
                media = evento.temperatura_c
                z_score = 0.0

            hist.append(evento.temperatura_c)

            ts_gen = datetime.fromisoformat(evento.timestamp_gen)
            ts_proc = datetime.now(timezone.utc)
            latencia_ms = max(0.0, (ts_proc - ts_gen).total_seconds() * 1000.0)

            cur.execute("""
                INSERT INTO mediciones (
                    event_id, sensor_id, sala, rack, zona_termica,
                    timestamp_gen, timestamp_proc, latencia_ms,
                    temperatura_c, humedad_relativa, punto_rocio_c, carga_cpu_rack_pct,
                    media_movil_c, z_score, es_anomalia_real, tipo_anomalia_real
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (event_id) DO NOTHING
            """, (
                evento.event_id, evento.sensor_id, evento.sala, evento.rack, evento.zona_termica,
                ts_gen, ts_proc, round(latencia_ms, 3),
                evento.temperatura_c, evento.humedad_relativa, evento.punto_rocio_c, evento.carga_cpu_rack_pct,
                round(media, 3), round(z_score, 3), evento.es_anomalia_real, evento.tipo_anomalia_real
            ))

            tipo_alerta = None
            severidad = None
            if evento.temperatura_c >= 30.0:
                tipo_alerta = "UMBRAL_CRITICO"
                severidad = "CRITICA"
            elif evento.temperatura_c >= 28.0 or abs(z_score) >= 3.2:
                tipo_alerta = "DERIVA_ANOMALA_ZSCORE"
                severidad = "ADVERTENCIA"

            if tipo_alerta:
                ts_alerta = datetime.now(timezone.utc)
                lat_alerta = max(0.0, (ts_alerta - ts_gen).total_seconds() * 1000.0)
                mensaje = f"[{severidad}] {evento.sensor_id} ({evento.sala}): {evento.temperatura_c}°C (Z={z_score:.2f})"
                cur.execute("""
                    INSERT INTO alertas (
                        event_id, sensor_id, sala, tipo_alerta, severidad,
                        temperatura_c, z_score, mensaje, latencia_alerta_ms
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """, (
                    evento.event_id, evento.sensor_id, evento.sala, tipo_alerta, severidad,
                    evento.temperatura_c, round(z_score, 3), mensaje, round(lat_alerta, 3)
                ))
                alertas_count += 1

            conn.commit()
            consumer.commit(message=msg, asynchronous=False)
            procesados += 1

            if procesados % 250 == 0:
                print(f"[STREAM] Procesados={procesados} | Alertas={alertas_count} | Última latencia={latencia_ms:.1f} ms")

    except KeyboardInterrupt:
        print(f"\n[STREAM PROCESSOR] Detenido. Total procesados={procesados}, alertas={alertas_count}")
    finally:
        cur.close()
        conn.close()
        consumer.close()

if __name__ == "__main__":
    main()