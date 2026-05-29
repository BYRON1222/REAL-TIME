"""
consumer/procesador_streaming.py
----------------------------------
Procesador Spark Structured Streaming que consume el tópico Kafka
'pedidos-en-vivo' y calcula KPIs de negocio en ventanas deslizantes.

Cada micro-batch contiene pedidos realizados en tiendas TechNova de
Sudamérica. Spark los procesa en tiempo real y publica métricas en consola.

KPIs calculados sobre ventanas deslizantes de 60 segundos (cada 15s):
  - Ingresos totales y transacciones globales
  - Ingresos por país sudamericano
  - Categoría de producto líder en ventas
  - Segmento de cliente más activo

Uso desde el contenedor:
    python consumer/procesador_streaming.py
    python consumer/procesador_streaming.py --broker tn_kafka:9092
"""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

# ── Esquema del evento JSON emitido por el productor ─────────────────────────

ESQUEMA_PEDIDO = StructType([
    StructField("pedido_id",   StringType(),  True),
    StructField("timestamp",   StringType(),  True),
    StructField("cliente_id",  StringType(),  True),
    StructField("pais",        StringType(),  True),
    StructField("tienda",      StringType(),  True),
    StructField("producto",    StringType(),  True),
    StructField("categoria",   StringType(),  True),
    StructField("cantidad",    IntegerType(), True),
    StructField("precio_cop",  DoubleType(),  True),
    StructField("ingreso_cop", DoubleType(),  True),
    StructField("canal_venta", StringType(),  True),
    StructField("metodo_pago", StringType(),  True),
    StructField("segmento",    StringType(),  True),
])

# ── Sesión Spark con conector Kafka ───────────────────────────────────────────

def crear_spark() -> SparkSession:
    paquetes = (
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "org.apache.kafka:kafka-clients:3.4.0"
    )
    return (
        SparkSession.builder
        .appName("TechNova — KPIs en Tiempo Real")
        .master("local[*]")
        .config("spark.jars.packages", paquetes)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )

# ── Pipeline de procesamiento ─────────────────────────────────────────────────

def lanzar_stream(spark: SparkSession, broker: str, topico: str) -> None:
    """
    Lee el stream de Kafka, parsea JSON, aplica ventanas temporales
    y escribe cuatro conjuntos de KPIs en consola cada 15 segundos.
    """

    # 1. Leer el stream crudo desde Kafka
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topico)
        .option("startingOffsets", "latest")
        .load()
    )

    # 2. Deserializar JSON y construir columnas tipadas
    pedidos = (
        raw
        .selectExpr("CAST(value AS STRING) AS json_raw", "timestamp AS kafka_ts")
        .select(
            F.from_json("json_raw", ESQUEMA_PEDIDO).alias("p"),
            F.col("kafka_ts"),
        )
        .select("p.*", "kafka_ts")
        .withColumn("evento_ts", F.to_timestamp("timestamp"))
    )

    VENTANA   = "60 seconds"
    DESLIZ    = "15 seconds"
    WATERMARK = "30 seconds"

    # ── KPI 1: Resumen global (ventana deslizante 60s / 15s) ─────────────────
    kpi_global = (
        pedidos
        .withWatermark("evento_ts", WATERMARK)
        .groupBy(F.window("evento_ts", VENTANA, DESLIZ).alias("ventana"))
        .agg(
            F.count("pedido_id").alias("pedidos"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
            F.sum("cantidad").alias("unidades"),
        )
        .select(
            F.col("ventana.start").alias("inicio"),
            F.col("ventana.end").alias("fin"),
            "pedidos", "ingresos_mill_cop", "ticket_promedio_cop", "unidades",
        )
        .orderBy("inicio")
    )

    # ── KPI 2: Ingresos por país (ventana 60s / 15s) ──────────────────────────
    kpi_pais = (
        pedidos
        .withWatermark("evento_ts", WATERMARK)
        .groupBy(F.window("evento_ts", VENTANA, DESLIZ), "pais")
        .agg(
            F.count("pedido_id").alias("pedidos"),
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
        )
        .select(
            F.col("window.start").alias("inicio"),
            "pais", "pedidos", "ingresos_mill_cop",
        )
        .orderBy("inicio", F.desc("ingresos_mill_cop"))
    )

    # ── KPI 3: Categorías más vendidas ────────────────────────────────────────
    kpi_categoria = (
        pedidos
        .withWatermark("evento_ts", WATERMARK)
        .groupBy(F.window("evento_ts", VENTANA, DESLIZ), "categoria")
        .agg(
            F.round(F.sum("ingreso_cop") / 1_000_000, 2).alias("ingresos_mill_cop"),
            F.count("pedido_id").alias("pedidos"),
            F.sum("cantidad").alias("unidades"),
        )
        .select(
            F.col("window.start").alias("inicio"),
            "categoria", "pedidos", "unidades", "ingresos_mill_cop",
        )
        .orderBy("inicio", F.desc("ingresos_mill_cop"))
    )

    # ── KPI 4: Segmentos de cliente más activos ───────────────────────────────
    kpi_segmento = (
        pedidos
        .withWatermark("evento_ts", WATERMARK)
        .groupBy(F.window("evento_ts", VENTANA, DESLIZ), "segmento")
        .agg(
            F.count("pedido_id").alias("pedidos"),
            F.round(F.avg("ingreso_cop"), 0).alias("ticket_promedio_cop"),
        )
        .select(
            F.col("window.start").alias("inicio"),
            "segmento", "pedidos", "ticket_promedio_cop",
        )
        .orderBy("inicio", F.desc("pedidos"))
    )

    # ── Lanzar las 4 queries de escritura en consola ──────────────────────────
    opciones_comunes = {"truncate": False, "numRows": 6}

    for df, nombre, modo in [
        (kpi_global,    "KPI_Global",    "complete"),
        (kpi_pais,      "KPI_Pais",      "complete"),
        (kpi_categoria, "KPI_Categoria", "complete"),
        (kpi_segmento,  "KPI_Segmento",  "complete"),
    ]:
        (
            df.writeStream
            .outputMode(modo)
            .format("console")
            .options(**opciones_comunes)
            .trigger(processingTime="15 seconds")
            .queryName(nombre)
            .start()
        )

    print("[Procesador] Stream activo. Esperando pedidos desde Kafka...")
    print("[Procesador] Ctrl+C para detener.\n")
    spark.streams.awaitAnyTermination()


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Procesador Spark Streaming — TechNova")
    parser.add_argument("--broker", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topico", default="pedidos-en-vivo")
    args = parser.parse_args()

    spark = crear_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"[Procesador] Broker Kafka: {args.broker}")
    print(f"[Procesador] Tópico: {args.topico}")

    lanzar_stream(spark, args.broker, args.topico)


if __name__ == "__main__":
    main()
