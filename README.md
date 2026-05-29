# Streaming en Tiempo Real con Apache Kafka y Spark

Implementación de un pipeline de procesamiento de eventos en tiempo real
para **TechNova**, cadena de electrónica con presencia en 5 países de
Sudamérica. El sistema captura pedidos en el momento exacto en que ocurren
y calcula KPIs de negocio con latencia de segundos.

---

## ¿Qué hace este proyecto?

Simula el flujo completo de una arquitectura **event-driven**:

1. Las tiendas y canales digitales generan pedidos continuamente
2. Cada pedido se publica como evento JSON en un tópico Kafka
3. Spark Structured Streaming consume esos eventos y calcula métricas
4. Los KPIs se actualizan cada 15 segundos en ventanas de 60 segundos

---

## Stack tecnológico

| Herramienta | Versión | Rol |
|-------------|---------|-----|
| Apache Kafka | 3.7.0 | Bus de mensajes / broker de eventos |
| Apache Spark | 3.5.1 | Motor de procesamiento streaming |
| Python | 3.11 | Lenguaje del productor y consumidor |
| Docker | - | Orquestación de contenedores |

---

## Estructura del proyecto

```text
technova_streaming/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── producer/
│   └── emisor_pedidos.py      # Publica eventos de pedidos en Kafka
└── consumer/
    └── procesador_streaming.py # Consume y calcula KPIs con Spark
```

---

## Cómo ejecutar

### 1. Construir la imagen

```bash
docker compose build --no-cache
```

### 2. Levantar los servicios

```bash
docker compose up -d
```

### 3. Terminal 1 — Iniciar el consumidor Spark

```bash
docker exec -it tn_app bash
python consumer/procesador_streaming.py
```

### 4. Terminal 2 — Iniciar el productor Kafka

```bash
docker exec -it tn_app bash
python producer/emisor_pedidos.py --pausa 0.5
```

---

## KPIs calculados en tiempo real

- **Global** — total de pedidos, ingresos y ticket promedio por ventana
- **Por país** — Colombia, Perú, Chile, Ecuador y Bolivia
- **Por categoría** — líneas de producto más vendidas
- **Por segmento** — comportamiento de cada tipo de cliente

---

## Parámetros del productor

| Parámetro | Descripción | Ejemplo |
|-----------|-------------|---------|
| `--pausa` | Segundos entre eventos | `--pausa 0.3` |
| `--limite` | Máximo de eventos a enviar | `--limite 500` |
| `--broker` | Dirección del broker Kafka | `--broker tn_kafka:9092` |