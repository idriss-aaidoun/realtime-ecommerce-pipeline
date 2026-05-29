from kafka import KafkaConsumer
from pymongo import MongoClient
import json

print("🔌 Connexion à MongoDB...")
# Utilisation des identifiants admin:secret définis dans le docker-compose
client = MongoClient("mongodb://admin:secret@localhost:27017/")
db = client["ecommerce"]

# Définition des topics à écouter (alignés avec generator.py)
TOPICS = [
    "ecommerce-clients",
    "ecommerce-products",
    "ecommerce-orders",
    "ecommerce-events"
]

print("🎧 Démarrage du Consumer Kafka Multi-Topics...")
consumer = KafkaConsumer(
    *TOPICS,
    # On se connecte sur le port externe configuré à l'étape 2
    bootstrap_servers=['localhost:29092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print(f"✅ En écoute sur les topics : {', '.join(TOPICS)}")
print("Attente des messages en temps réel...\n")

try:
    for message in consumer:
        topic = message.topic
        data = message.value
        
        # Routage dynamique vers la collection MongoDB correspondante
        if topic == "ecommerce-clients":
            db["clients"].insert_one(data)
            print(f"👤 Client inséré : {data.get('customer_id')}")
            
        elif topic == "ecommerce-products":
            db["products"].insert_one(data)
            print(f"📦 Produit inséré : {data.get('product_id')}")
            
        elif topic == "ecommerce-orders":
            db["orders"].insert_one(data)
            print(f"🛒 Commande insérée : {data.get('order_id')} | Montant: {data.get('total_amount')}€")
            
        elif topic == "ecommerce-events":
            db["events"].insert_one(data)
            print(f"🖱️ Événement inséré : {data.get('event_type')} par {data.get('customer_id')}")

except KeyboardInterrupt:
    print("\n🛑 Arrêt manuel du Consumer.")
except Exception as e:
    print(f"\n❌ Erreur rencontrée : {e}")
finally:
    consumer.close()
    client.close()
    print("🔌 Connexions fermées proprement.")