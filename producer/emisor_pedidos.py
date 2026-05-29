"""
producer/emisor_pedidos.py
--------------------------
Simula el flujo de pedidos en tiempo real de las tiendas TechNova.
Cada vez que un cliente completa una compra (en tienda física o canal digital),
el sistema de punto de venta genera un evento JSON que este emisor
publica en el tópico Kafka 'pedidos-en-vivo'.

En producción, cada terminal POS o pasarela de pago publica directamente.
Aquí lo simulamos con datos aleatorios a frecuencia configurable.

Uso:
    python producer/emisor_pedidos.py                   # 1 evento/segundo
    python producer/emisor_pedidos.py --pausa 0.3       # ~3 eventos/segundo
    python producer/emisor_pedidos.py --limite 200      # solo 200 eventos
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

# ── Catálogo de simulación ────────────────────────────────────────────────────

PRODUCTOS = [
    ("Smartphone Samsung A35",      "Celulares y Tablets",   1_200_000),
    ("Tablet Lenovo Tab M10",        "Celulares y Tablets",     850_000),
    ("Laptop HP 15 Core i5",         "Computadores",          2_800_000),
    ("Monitor LG 24\" FHD",          "Monitores y TV",          680_000),
    ("Televisor TCL 43\" 4K",        "Monitores y TV",        1_500_000),
    ("Auriculares Sony WH-1000XM5",  "Audio",                   950_000),
    ("Bocina JBL Flip 6",            "Audio",                   420_000),
    ("Teclado Mecánico Redragon",    "Accesorios PC",           180_000),
    ("Mouse Logitech MX Master 3",   "Accesorios PC",           310_000),
    ("SSD Kingston 1TB",             "Almacenamiento",          210_000),
    ("Memoria RAM Corsair 16GB",     "Componentes",             175_000),
    ("Webcam Logitech C920",         "Periféricos",             230_000),
    ("Cargador Inalámbrico 15W",     "Accesorios Móviles",       65_000),
    ("Hub USB-C 7 en 1",             "Periféricos",              95_000),
    ("Router TP-Link Archer AX55",   "Redes y Conectividad",    290_000),
]

TIENDAS = {
    "Colombia": [f"TN-CO-{i:03d}" for i in range(1, 16)],
    "Perú":     [f"TN-PE-{i:03d}" for i in range(1, 11)],
    "Chile":    [f"TN-CL-{i:03d}" for i in range(1, 11)],
    "Ecuador":  [f"TN-EC-{i:03d}" for i in range(1,  8)],
    "Bolivia":  [f"TN-BO-{i:03d}" for i in range(1,  6)],
}

CANALES   = ["Tienda Física", "App TechNova", "Sitio Web", "Marketplace", "Televentas"]
PAGOS     = ["Efectivo", "Tarjeta Débito", "Tarjeta Crédito", "Cuotas Sin Interés", "Nequi/Yape/Khipu"]
SEGMENTOS = ["Consumidor Final", "Empresas PYME", "Estudiante", "Gamer", "Profesional"]

# ── Generador de eventos ──────────────────────────────────────────────────────

def crear_pedido() -> dict:
    """Construye un evento de pedido con todos los campos del esquema."""
    producto, categoria, precio_base = random.choice(PRODUCTOS)
    pais = random.choice(list(TIENDAS.keys()))
    tienda = random.choice(TIENDAS[pais])
    cantidad = random.randint(1, 4)
    precio = round(precio_base * random.uniform(0.92, 1.08), -2)

    return {
        "pedido_id":    str(uuid.uuid4()),
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "cliente_id":   f"CLI-{random.randint(100_000, 999_999)}",
        "pais":         pais,
        "tienda":       tienda,
        "producto":     producto,
        "categoria":    categoria,
        "cantidad":     cantidad,
        "precio_cop":   precio,
        "ingreso_cop":  round(cantidad * precio, -2),
        "canal_venta":  random.choice(CANALES),
        "metodo_pago":  random.choice(PAGOS),
        "segmento":     random.choice(SEGMENTOS),
    }

# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Emisor Kafka — TechNova Pedidos en Vivo")
    parser.add_argument("--broker",  default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topico",  default="pedidos-en-vivo")
    parser.add_argument("--pausa",   type=float, default=1.0,  help="Segundos entre eventos")
    parser.add_argument("--limite",  type=int,   default=0,    help="0 = sin límite")
    args = parser.parse_args()

    emisor = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    print(f"[Emisor] Conectado a: {args.broker}")
    print(f"[Emisor] Tópico: '{args.topico}'  |  Pausa: {args.pausa}s")
    print("[Emisor] Ctrl+C para detener\n")

    publicados = 0
    try:
        while args.limite == 0 or publicados < args.limite:
            pedido = crear_pedido()
            emisor.send(args.topico, value=pedido)
            publicados += 1
            print(
                f"[{publicados:>6}] {pedido['timestamp'][11:19]}  "
                f"{pedido['tienda']} | {pedido['producto']:30s} | "
                f"COP {pedido['ingreso_cop']:>10,.0f} | {pedido['canal_venta']}"
            )
            time.sleep(args.pausa)
    except KeyboardInterrupt:
        print("\n[Emisor] Detenido por el usuario.")
    finally:
        emisor.flush()
        emisor.close()
        print(f"[Emisor] Pedidos publicados: {publicados:,}")


if __name__ == "__main__":
    main()
