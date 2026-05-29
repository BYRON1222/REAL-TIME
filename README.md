# TechNova Real-Time Analytics — Apache Kafka + Spark Streaming

Proyecto académico que implementa un pipeline de **procesamiento en tiempo real** para **TechNova**, la cadena de tiendas de electrónica en Sudamérica. Cada vez que un cliente realiza una compra en cualquier tienda de Colombia, Perú, Chile, Ecuador o Bolivia, el pedido viaja en tiempo real a través de Kafka y Spark Streaming lo convierte en KPIs ejecutivos.

Este proyecto complementa el **TechNova DataOps Lakehouse** (proyecto anterior), completando la arquitectura de datos de extremo a extremo.

---

## Arquitectura del Pipeline

```
Terminales POS          Kafka                Spark Streaming        Consola / Dashboard
─────────────────  →  ────────────────  →  ───────────────────  →  ──────────────────────
Eventos de pedido       Tópico:              KPIs por ventana         Ingresos en vivo
en tiempo real          pedidos-en-vivo      deslizante 60s           por país y categoría
(simulados aquí)        (broker local)       cada 15 segundos
```

**Componentes:**
- **Emisor Python** — simula terminales POS publicando pedidos JSON en Kafka
- **Apache Kafka** — broker que desacopla generación y procesamiento de eventos
- **Spark Structured Streaming** — consume el tópico y calcula KPIs en ventanas temporales
- **Zookeeper** — coordinador del clúster Kafka

---

## Estructura del proyecto

```text
technova_streaming/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── producer/
│   └── emisor_pedidos.py          # Publica pedidos de compra en Kafka
└── consumer/
    └── procesador_streaming.py    # Spark lee Kafka y calcula KPIs en tiempo real
```

---

## KPIs calculados en tiempo real

El procesador Spark genera cuatro tablas de métricas sobre **ventanas deslizantes de 60 segundos** (actualizadas cada 15s):

| KPI | Descripción |
|-----|-------------|
| **KPI Global** | Pedidos, ingresos (COP), ticket promedio, unidades vendidas |
| **KPI por País** | Ingresos y pedidos desglosados por los 5 países sudamericanos |
| **KPI por Categoría** | Categorías de producto más activas (Celulares, Computadores, Audio, etc.) |
| **KPI por Segmento** | Segmento de cliente más activo y su ticket promedio |

---

## Requisitos previos

- Docker Desktop instalado y en ejecución
- Terminal bash o PowerShell

---

## Ejecución paso a paso

### 1. Construir las imágenes

```bash
docker compose build
```

### 2. Levantar Kafka, Zookeeper y el contenedor de la app

```bash
docker compose up -d
```

### 3. Verificar los contenedores activos

```bash
docker ps
```
Deberías ver: `tn_zookeeper`, `tn_kafka`, `tn_app`

### 4. Crear el tópico Kafka

```bash
docker exec -it tn_kafka bash
```
Dentro del contenedor Kafka:
```bash
kafka-topics.sh --create --topic pedidos-en-vivo --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
kafka-topics.sh --list --bootstrap-server localhost:9092
```
Salir con `exit`.

### 5. Abrir dos terminales

**Terminal A — Procesador Spark (inícialo primero):**
```bash
docker exec -it tn_app bash
python consumer/procesador_streaming.py --broker tn_kafka:9092
```

**Terminal B — Emisor de pedidos:**
```bash
docker exec -it tn_app bash
python producer/emisor_pedidos.py --broker tn_kafka:9092 --pausa 1
```

### 6. Observar los KPIs actualizándose

En la Terminal A verás cuatro tablas que se refrescan cada 15 segundos con los KPIs calculados por Spark sobre los pedidos que llegan desde el emisor.

---

## Evidencias recomendadas (capturas de pantalla)

1. `docker compose build` — construcción exitosa
2. `docker ps` — tres contenedores activos
3. Creación del tópico `pedidos-en-vivo` y verificación con `--list`
4. Terminal del emisor mostrando pedidos publicados en tiempo real
5. Terminal del procesador mostrando los cuatro KPIs actualizándose
6. Captura con ambas terminales visibles simultáneamente

---

## Conceptos clave

**¿Por qué Kafka actúa como intermediario?**
Kafka garantiza que ningún pedido se pierda aunque el procesador Spark se reinicie. Los mensajes persisten en el broker hasta que son confirmados por el consumidor, lo que es esencial en entornos de producción donde los sistemas pueden caer o escalar.

**¿Qué es una ventana deslizante de 60s/15s?**
En lugar de procesar pedido por pedido, Spark agrupa todos los eventos de los últimos 60 segundos y calcula las métricas sobre ese conjunto. Como la ventana desliza cada 15s, se publican resultados frescos cada cuarto de minuto — balance entre latencia y estabilidad de los KPIs.

**Diferencia con el proyecto Lakehouse:**
El Lakehouse procesa el historial completo de ventas en batch (millones de registros, tarda minutos). El pipeline streaming procesa cada pedido en menos de un segundo. Ambos son complementarios: streaming para alertas y dashboards en vivo, batch para análisis histórico y modelos predictivos.
