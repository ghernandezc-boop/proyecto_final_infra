CREATE TABLE IF NOT EXISTS mediciones (
    event_id UUID PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    sala VARCHAR(50) NOT NULL,
    rack VARCHAR(50) NOT NULL,
    zona_termica VARCHAR(30) NOT NULL,
    timestamp_gen TIMESTAMPTZ NOT NULL,
    timestamp_proc TIMESTAMPTZ NOT NULL,
    latencia_ms DOUBLE PRECISION NOT NULL,
    temperatura_c DOUBLE PRECISION NOT NULL,
    humedad_relativa DOUBLE PRECISION NOT NULL,
    punto_rocio_c DOUBLE PRECISION NOT NULL,
    carga_cpu_rack_pct DOUBLE PRECISION NOT NULL,
    media_movil_c DOUBLE PRECISION,
    z_score DOUBLE PRECISION,
    es_anomalia_real BOOLEAN NOT NULL,
    tipo_anomalia_real VARCHAR(50)
);

CREATE INDEX idx_mediciones_sensor_ts ON mediciones(sensor_id, timestamp_gen DESC);
CREATE INDEX idx_mediciones_sala ON mediciones(sala);

CREATE TABLE IF NOT EXISTS alertas (
    alerta_id SERIAL PRIMARY KEY,
    event_id UUID REFERENCES mediciones(event_id),
    sensor_id VARCHAR(50) NOT NULL,
    sala VARCHAR(50) NOT NULL,
    tipo_alerta VARCHAR(50) NOT NULL,
    severidad VARCHAR(20) NOT NULL,
    temperatura_c DOUBLE PRECISION NOT NULL,
    z_score DOUBLE PRECISION,
    mensaje TEXT NOT NULL,
    latencia_alerta_ms DOUBLE PRECISION NOT NULL,
    creada_en TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dlq_eventos (
    dlq_id SERIAL PRIMARY KEY,
    recibido_en TIMESTAMPTZ DEFAULT NOW(),
    motivo_error TEXT NOT NULL,
    payload_crudo TEXT NOT NULL
);