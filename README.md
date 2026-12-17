# 🌡️ Monitoreo Térmico IoT — Arquitectura Big Data (INFB6074)

Sistema de monitoreo térmico en tiempo real basado en una arquitectura híbrida desacoplada con **Apache Kafka**, **PostgreSQL** (*Hot Path*), **S3 / LocalStack en Apache Parquet** (*Cold Path*) y **Streamlit**.

## 🏗️ Arquitectura
[Simulador IoT] ──► [Kafka: telemetria-raw] ──┬──► [Stream Processor] ──► [PostgreSQL] ──► [Dashboard Streamlit]
│         │ (inválidos)
│         └──► [Kafka: telemetria-dlq] ──► [Tabla dlq_eventos]
└──► [Data Lake Writer] ──► [S3 / LocalStack (.parquet)]

.\.venv\Scripts\Activate.ps1

# Terminal 1: Procesador de stream
python src\consumer\stream_processor.py

# Terminal 2: Simulador IoT (ejemplo: 3.000 eventos)
python src\producer\simulator.py --sensors 20 --rate 500 --duration 6 --mode anomaly

streamlit run src\dashboard\app.py

python experiments\exportar_csv.py
