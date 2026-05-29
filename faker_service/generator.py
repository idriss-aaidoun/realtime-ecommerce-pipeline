from faker import Faker
from kafka import KafkaProducer
from datetime import datetime, timezone
import random
import json
import time
import os
import csv


fake = Faker("fr_FR")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GENERATION_RATE_PER_SECOND = int(os.getenv("GENERATION_RATE_PER_SECOND", "5"))
DATA_DIR = os.getenv("DATA_DIR", "data")

os.makedirs(DATA_DIR, exist_ok=True)

TOPIC_CLIENTS = "ecommerce-clients"
TOPIC_PRODUCTS = "ecommerce-products"
TOPIC_ORDERS = "ecommerce-orders"
TOPIC_EVENTS = "ecommerce-events"

CATEGORIES = [
    "Informatique",
    "Téléphones",
    "Vêtements",
    "Maison",
    "Beauté",
    "Sport",
    "Livres",
    "Jeux vidéo"
]

ORDER_STATUS = [
    "pending",
    "confirmed",
    "shipped",
    "delivered",
    "cancelled"
]

EVENT_TYPES = [
    "product_view",
    "add_to_cart",
    "cart_abandon",
    "purchase"
]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def write_csv(filename, fieldnames, row):
    file_path = os.path.join(DATA_DIR, filename)
    file_exists = os.path.exists(file_path)

    with open(file_path, mode="a", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)

        if not file_exists:
            writer.writeheader()

        writer.writerow(row)


def save_customer_csv(customer):
    write_csv(
        "customers.csv",
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "age",
            "city",
            "country",
            "created_at"
        ],
        customer
    )


def save_product_csv(product):
    write_csv(
        "products.csv",
        [
            "product_id",
            "name",
            "category",
            "price",
            "stock",
            "supplier",
            "created_at"
        ],
        product
    )


def save_order_csv(order):
    order_row = {
        "order_id": order["order_id"],
        "customer_id": order["customer"]["customer_id"],
        "first_name": order["customer"]["first_name"],
        "last_name": order["customer"]["last_name"],
        "city": order["customer"]["city"],
        "country": order["customer"]["country"],
        "total_amount": order["total_amount"],
        "status": order["status"],
        "created_at": order["created_at"]
    }

    write_csv(
        "orders.csv",
        [
            "order_id",
            "customer_id",
            "first_name",
            "last_name",
            "city",
            "country",
            "total_amount",
            "status",
            "created_at"
        ],
        order_row
    )

    for item in order["items"]:
        item_row = {
            "order_id": order["order_id"],
            "product_id": item["product_id"],
            "product_name": item["product_name"],
            "category": item["category"],
            "quantity": item["quantity"],
            "unit_price": item["unit_price"],
            "item_total": item["item_total"]
        }

        write_csv(
            "order_items.csv",
            [
                "order_id",
                "product_id",
                "product_name",
                "category",
                "quantity",
                "unit_price",
                "item_total"
            ],
            item_row
        )


def save_event_csv(event):
    write_csv(
        "events.csv",
        [
            "event_id",
            "event_type",
            "customer_id",
            "product_id",
            "product_category",
            "city",
            "country",
            "created_at"
        ],
        event
    )


def create_kafka_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda data: json.dumps(
                    data,
                    ensure_ascii=False
                ).encode("utf-8")
            )
            print("Connexion à Kafka réussie.")
            return producer

        except Exception as e:
            print("Kafka n'est pas encore disponible.")
            print("Nouvelle tentative dans 5 secondes...")
            print("Erreur :", e)
            time.sleep(5)


def send_to_kafka(producer, topic, data):
    producer.send(topic, value=data)
    producer.flush()
    print(f"Message envoyé vers {topic}")


def generate_customer():
    return {
        "customer_id": fake.uuid4(),
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "age": random.randint(18, 70),
        "city": fake.city(),
        "country": fake.country(),
        "created_at": now_iso()
    }


def generate_product():
    category = random.choice(CATEGORIES)

    return {
        "product_id": fake.uuid4(),
        "name": fake.word().capitalize() + " " + category,
        "category": category,
        "price": round(random.uniform(20, 5000), 2),
        "stock": random.randint(0, 500),
        "supplier": fake.company(),
        "created_at": now_iso()
    }


def generate_order(customers, products):
    customer = random.choice(customers)
    number_of_items = random.randint(1, 4)

    items = []
    total_amount = 0

    for _ in range(number_of_items):
        product = random.choice(products)
        quantity = random.randint(1, 5)
        unit_price = product["price"]
        item_total = round(quantity * unit_price, 2)

        items.append({
            "product_id": product["product_id"],
            "product_name": product["name"],
            "category": product["category"],
            "quantity": quantity,
            "unit_price": unit_price,
            "item_total": item_total
        })

        total_amount += item_total

    return {
        "order_id": fake.uuid4(),
        "customer": {
            "customer_id": customer["customer_id"],
            "first_name": customer["first_name"],
            "last_name": customer["last_name"],
            "city": customer["city"],
            "country": customer["country"]
        },
        "items": items,
        "total_amount": round(total_amount, 2),
        "status": random.choice(ORDER_STATUS),
        "created_at": now_iso()
    }


def generate_event(customers, products):
    customer = random.choice(customers)
    product = random.choice(products)

    return {
        "event_id": fake.uuid4(),
        "event_type": random.choice(EVENT_TYPES),
        "customer_id": customer["customer_id"],
        "product_id": product["product_id"],
        "product_category": product["category"],
        "city": customer["city"],
        "country": customer["country"],
        "created_at": now_iso()
    }


def main():
    print("Démarrage du générateur Faker...")
    print("Kafka bootstrap servers :", KAFKA_BOOTSTRAP_SERVERS)
    print("Dossier CSV :", DATA_DIR)

    producer = create_kafka_producer()

    customers = []
    products = []

    print("Génération initiale des clients...")

    for _ in range(20):
        customer = generate_customer()
        customers.append(customer)

        send_to_kafka(producer, TOPIC_CLIENTS, customer)
        save_customer_csv(customer)

    print("Génération initiale des produits...")

    for _ in range(30):
        product = generate_product()
        products.append(product)

        send_to_kafka(producer, TOPIC_PRODUCTS, product)
        save_product_csv(product)

    print("Génération continue des données e-commerce...")

    while True:
        try:
            data_type = random.choices(
                population=["customer", "product", "order", "event"],
                weights=[1, 1, 4, 6],
                k=1
            )[0]

            if data_type == "customer":
                customer = generate_customer()
                customers.append(customer)

                send_to_kafka(producer, TOPIC_CLIENTS, customer)
                save_customer_csv(customer)

            elif data_type == "product":
                product = generate_product()
                products.append(product)

                send_to_kafka(producer, TOPIC_PRODUCTS, product)
                save_product_csv(product)

            elif data_type == "order":
                order = generate_order(customers, products)

                send_to_kafka(producer, TOPIC_ORDERS, order)
                save_order_csv(order)

            elif data_type == "event":
                event = generate_event(customers, products)

                send_to_kafka(producer, TOPIC_EVENTS, event)
                save_event_csv(event)

            time.sleep(1 / GENERATION_RATE_PER_SECOND)

        except KeyboardInterrupt:
            print("Arrêt manuel du générateur.")
            break

        except Exception as e:
            print("Erreur pendant la génération :", e)
            time.sleep(2)


if __name__ == "__main__":
    main()