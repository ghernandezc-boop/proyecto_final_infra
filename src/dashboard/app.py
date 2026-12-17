import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px
import boto3

# Configuración de la página
st.set_page_config(
    page_title="Monitoreo Térmico Big Data",
    page_icon="🌡️",
    layout="wide"
)

st.title("🌡️ Dashboard de Monitoreo Térmico — Arquitectura Big Data")
st.markdown("Visualización en tiempo real del **Hot Path (PostgreSQL)** y estado del **Cold Path (S3 / Apache Parquet)**.")

# --- CONEXIÓN A POSTGRESQL ---
def get_connection():
    return psycopg2.connect(
        host="127.0.0.1",
        port=5433,
        dbname="telemetria_db",
        user="admin_iot",
        password="utem_bigdata_2026"
    )

@st.cache_data(ttl=5)
def cargar_datos():
    conn = get_connection()
    df_med = pd.read_sql(
        "SELECT * FROM mediciones ORDER BY timestamp_gen DESC LIMIT 5000",
        conn
    )
    df_alertas = pd.read_sql(
        "SELECT * FROM alertas ORDER BY creada_en DESC LIMIT 200",
        conn
    )
    total_med = pd.read_sql("SELECT COUNT(*) AS n FROM mediciones", conn)["n"].iloc[0]
    total_alertas = pd.read_sql("SELECT COUNT(*) AS n FROM alertas", conn)["n"].iloc[0]
    total_dlq = pd.read_sql("SELECT COUNT(*) AS n FROM dlq_eventos", conn)["n"].iloc[0]
    conn.close()
    return df_med, df_alertas, int(total_med), int(total_alertas), int(total_dlq)

# Cargar datos
try:
    df_mediciones, df_alertas, total_med, total_alertas, total_dlq = cargar_datos()
    df_mediciones = df_mediciones.sort_values("timestamp_gen")
except Exception as e:
    st.error(f"Error conectando a PostgreSQL: {e}")
    st.stop()

# --- KPIs SUPERIORES ---
kpi1, kpi2, kpi3, kpi4 = st.columns(4)
kpi1.metric("Total Mediciones (Hot Path)", f"{total_med:,}")
kpi2.metric("Alertas Detectadas", f"{total_alertas:,}")
kpi3.metric("Eventos DLQ (Corruptos)", f"{total_dlq:,}")
temp_prom = df_mediciones["temperatura_c"].mean() if not df_mediciones.empty else 0
kpi4.metric("Temp. Promedio (reciente)", f"{temp_prom:.2f} °C")

st.divider()

# --- SECCIÓN PRINCIPAL: GRÁFICO + TABLA ---
col_izq, col_der = st.columns([1.4, 1])

with col_izq:
    st.subheader("📈 Evolución Térmica por Sala")

    # --- FILTROS PARA HACERLO LEGIBLE ---
    col_f1, col_f2, col_f3 = st.columns(3)

    with col_f1:
        salas_disponibles = sorted(df_mediciones["sala"].unique()) if not df_mediciones.empty else []
        salas_sel = st.multiselect(
            "Filtrar por sala:",
            options=salas_disponibles,
            default=salas_disponibles[:1]  # Por defecto muestra solo 1 sala
        )

    with col_f2:
        n_eventos = st.slider(
            "Últimos eventos:",
            min_value=50,
            max_value=500,
            value=100,
            step=50
        )

    with col_f3:
        suavizar = st.checkbox("Suavizar (media móvil)", value=True)

    # Aplicar filtros
    if not df_mediciones.empty and salas_sel:
        df_plot = df_mediciones[df_mediciones["sala"].isin(salas_sel)].tail(n_eventos).copy()

        if suavizar and not df_plot.empty:
            df_plot["temperatura_c"] = (
                df_plot.groupby("sala")["temperatura_c"]
                .transform(lambda x: x.rolling(window=5, min_periods=1).mean())
            )

        fig = px.line(
            df_plot,
            x="timestamp_gen",
            y="temperatura_c",
            color="sala",
            title=f"Evolución Térmica ({len(df_plot)} eventos)"
        )
        fig.add_hline(y=30, line_dash="dash", line_color="red", annotation_text="Umbral Crítico (30°C)")
        fig.add_hline(y=28, line_dash="dash", line_color="orange", annotation_text="Umbral Advertencia (28°C)")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Selecciona al menos una sala para visualizar el gráfico.")

with col_der:
    st.subheader("🚨 Últimas Alertas Generadas")

    if not df_alertas.empty:
        tipos_alerta = ["TODAS"] + sorted(df_alertas["tipo_alerta"].unique().tolist())
        tipo_sel = st.selectbox("Filtrar por tipo de alerta:", tipos_alerta)

        df_alertas_view = df_alertas if tipo_sel == "TODAS" else df_alertas[df_alertas["tipo_alerta"] == tipo_sel]
        st.dataframe(
            df_alertas_view[["creada_en", "sensor_id", "tipo_alerta", "temperatura_c"]],
            use_container_width=True,
            height=420
        )
    else:
        st.info("Aún no hay alertas registradas.")

st.divider()

# --- ESTADO DEL DATA LAKE (S3 / PARQUET) ---
st.subheader("🗄️ Estado del Data Lake (Archivos Apache Parquet en S3)")

try:
    s3 = boto3.client(
        "s3",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1"
    )
    resp = s3.list_objects_v2(Bucket="datalake-historico")
    if "Contents" in resp:
        archivos = [
            {"Archivo (Key)": obj["Key"], "Tamaño (KB)": round(obj["Size"] / 1024, 2), "Última Modificación": obj["LastModified"]}
            for obj in resp["Contents"]
        ]
        st.dataframe(pd.DataFrame(archivos), use_container_width=True)
    else:
        st.info("El bucket S3 está conectado, pero aún no hay archivos Parquet guardados.")
except Exception as e:
    st.warning(f"Data Lake S3 no disponible: {e}")

# Botón para recargar manualmente
if st.button("🔄 Actualizar datos ahora"):
    st.cache_data.clear()
    st.rerun()