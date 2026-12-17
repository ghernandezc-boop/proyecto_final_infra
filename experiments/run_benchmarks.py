import csv
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
import psycopg2

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from src.producer.simulator import generar_evento

def get_conn():
    return psycopg2.connect(
        host="127.0.0.1", port=5433, dbname="telemetria_db",
        user="admin_iot", password="utem_bigdata_2026"
    )

def limpiar_bd():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE alertas, mediciones, dlq_eventos RESTART IDENTITY CASCADE;")
    conn.commit()
    cur.close()
    conn.close()

def experimento_linea_base_directa(n_eventos: int):
    """Condición A: Inserción directa a PostgreSQL sin Kafka."""
    limpiar_bd()
    conn = get_conn()
    cur = conn.cursor()
    latencias = []
    t0 = time.perf_counter()

    for i in range(n_eventos):
        ev = generar_evento((i % 20) + 1, "normal", i // 20)
        ts_gen = datetime.fromisoformat(ev["timestamp_gen"])
        ts_proc = datetime.now(timezone.utc)
        lat = (ts_proc - ts_gen).total_seconds() * 1000.0
        latencias.append(lat)
        cur.execute("""
            INSERT INTO mediciones (
                event_id, sensor_id, sala, rack, zona_termica,
                timestamp_gen, timestamp_proc, latencia_ms,
                temperatura_c, humedad_relativa, punto_rocio_c, carga_cpu_rack_pct,
                media_movil_c, z_score, es_anomalia_real, tipo_anomalia_real
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            ev["event_id"], ev["sensor_id"], ev["sala"], ev["rack"], ev["zona_termica"],
            ts_gen, ts_proc, lat,
            ev["temperatura_c"], ev["humedad_relativa"], ev["punto_rocio_c"], ev["carga_cpu_rack_pct"],
            ev["temperatura_c"], 0.0, ev["es_anomalia_real"], ev["tipo_anomalia_real"]
        ))
        conn.commit()

    duracion = time.perf_counter() - t0
    cur.close()
    conn.close()
    latencias.sort()
    p95 = latencias[int(0.95 * len(latencias))]
    return {
        "throughput_ev_s": round(n_eventos / duracion, 2),
        "latencia_media_ms": round(statistics.mean(latencias), 2),
        "latencia_p95_ms": round(p95, 2),
        "perdida_pct": 0.0
    }

def experimento_kafka_desacoplado(n_eventos: int):
    """Condición B: Ingesta desacoplada vía Apache Kafka + Stream Processor."""
    limpiar_bd()
    proc_consumer = subprocess.Popen([sys.executable, "src/consumer/stream_processor.py"])
    time.sleep(3)

    t0 = time.perf_counter()
    subprocess.run([
        sys.executable, "src/producer/simulator.py",
        "--sensors", "20", "--rate", "500",
        "--duration", str(max(1, n_eventos // 500)),
        "--mode", "anomaly", "--seed", "42"
    ], check=True)

    conn = get_conn()
    cur = conn.cursor()
    for _ in range(30):
        cur.execute("SELECT COUNT(*) FROM mediciones")
        m_cnt = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM dlq_eventos")
        d_cnt = cur.fetchone()[0]
        if (m_cnt + d_cnt) >= n_eventos:
            break
        time.sleep(0.5)

    duracion = time.perf_counter() - t0
    proc_consumer.terminate()
    proc_consumer.wait()

    cur.execute("SELECT COUNT(*), AVG(latencia_ms), PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latencia_ms) FROM mediciones")
    cnt, avg_lat, p95_lat = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM dlq_eventos")
    dlq_cnt = cur.fetchone()[0]

    total_recibidos = cnt + dlq_cnt
    perdida = max(0.0, ((n_eventos - total_recibidos) / n_eventos) * 100.0)

    cur.close()
    conn.close()
    return {
        "throughput_ev_s": round(total_recibidos / duracion, 2),
        "latencia_media_ms": round(float(avg_lat or 0), 2),
        "latencia_p95_ms": round(float(p95_lat or 0), 2),
        "perdida_pct": round(perdida, 3)
    }

def calcular_metricas_deteccion():
    """Calcula Precision, Recall y F1-Score sobre la última ejecución."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        SELECT
            SUM(CASE WHEN m.es_anomalia_real = TRUE AND a.alerta_id IS NOT NULL THEN 1 ELSE 0 END) AS tp,
            SUM(CASE WHEN m.es_anomalia_real = FALSE AND a.alerta_id IS NOT NULL THEN 1 ELSE 0 END) AS fp,
            SUM(CASE WHEN m.es_anomalia_real = TRUE AND a.alerta_id IS NULL THEN 1 ELSE 0 END) AS fn
        FROM mediciones m
        LEFT JOIN alertas a ON m.event_id = a.event_id
    """)
    tp, fp, fn = [int(x or 0) for x in cur.fetchone()]
    cur.close()
    conn.close()

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    return tp, fp, fn, round(precision, 4), round(recall, 4), round(f1, 4)

def main():
    os.makedirs("experiments/results", exist_ok=True)
    csv_path = "experiments/results/resultados_experimentos.csv"
    n_eventos = 2000
    repeticiones = 3

    filas = []
    print("=== INICIANDO BENCHMARK EXPERIMENTAL (3 REPETICIONES POR CONDICIÓN) ===")

    for rep in range(1, repeticiones + 1):
        print(f"\n--- Repetición {rep}/{repeticiones}: Condición A (Directo a PostgreSQL) ---")
        res_a = experimento_linea_base_directa(n_eventos)
        print("Resultado A:", res_a)
        filas.append({"experimento": "Exp1_Ingesta", "configuracion": "A_Directo_Postgres", "repeticion": rep, **res_a})

        print(f"--- Repetición {rep}/{repeticiones}: Condición B (Desacoplado con Kafka) ---")
        res_b = experimento_kafka_desacoplado(n_eventos)
        print("Resultado B:", res_b)
        filas.append({"experimento": "Exp1_Ingesta", "configuracion": "B_Kafka_Desacoplado", "repeticion": rep, **res_b})

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=filas[0].keys())
        writer.writeheader()
        writer.writerows(filas)

    tp, fp, fn, prec, rec, f1 = calcular_metricas_deteccion()
    print(f"\n=== MÉTRICAS DE DETECCIÓN DE ANOMALÍAS (ÚLTIMA CORRIDA) ===")
    print(f"TP={tp}, FP={fp}, FN={fn} | Precision={prec} | Recall={rec} | F1-Score={f1}")
    print(f"\n✅ Resultados reales guardados en: {csv_path}")

if __name__ == "__main__":
    main()