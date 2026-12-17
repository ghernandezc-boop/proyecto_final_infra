import pandas as pd
import psycopg2

conn = psycopg2.connect(
    host="127.0.0.1",
    port=5433,
    dbname="telemetria_db",
    user="admin_iot",
    password="utem_bigdata_2026"
)

# Exportar todas las mediciones
df_mediciones = pd.read_sql("SELECT * FROM mediciones ORDER BY timestamp_gen", conn)
df_mediciones.to_csv("experiments/results/todas_las_mediciones.csv", index=False)
print(f"Exportadas {len(df_mediciones):,} mediciones -> experiments/results/todas_las_mediciones.csv")

# Exportar todas las alertas
df_alertas = pd.read_sql("SELECT * FROM alertas ORDER BY creada_en", conn)
df_alertas.to_csv("experiments/results/todas_las_alertas.csv", index=False)
print(f"Exportadas {len(df_alertas):,} alertas -> experiments/results/todas_las_alertas.csv")

# Exportar eventos corruptos (DLQ)
df_dlq = pd.read_sql("SELECT * FROM dlq_eventos", conn)
df_dlq.to_csv("experiments/results/todos_los_dlq.csv", index=False)
print(f"Exportados {len(df_dlq):,} eventos DLQ -> experiments/results/todos_los_dlq.csv")

conn.close()