import pandas as pd
from pymongo import MongoClient
import time
import sys

print("🔌 Connexion à MongoDB...")
try:
    # Connexion à ton conteneur MongoDB local (identifiants de ton équipe)
    client = MongoClient("mongodb://admin:secret@localhost:27017/")
    db = client["ecommerce"]
    # Un petit ping pour être sûr que ça répond
    client.admin.command('ping')
    print("✅ Connecté avec succès à la base 'ecommerce' !")
except Exception as e:
    print(f"❌ Erreur de connexion MongoDB : {e}")
    sys.exit(1)

def run_transformations():
    print("\n🔄 [Batch] Démarrage de la transformation des données avec Pandas...")
    
    # 1. EXTRACTION : On récupère les commandes brutes insérées par le consumer
    orders_cursor = db["orders"].find()
    orders_list = list(orders_cursor)
    
    if not orders_list:
        print("⚠️ La collection 'orders' est vide pour le moment. En attente de données du générateur...")
        return

    # Chargement dans un DataFrame Pandas
    df = pd.DataFrame(orders_list)
    
    # 2. NETTOYAGE : Suppression de l'ID interne Mongo pour éviter les doublons au réimport
    if '_id' in df.columns:
        df = df.drop(columns=['_id'])
        
    # Conversion des types de données
    df['created_at'] = pd.to_datetime(df['created_at'])
    df['total_amount'] = pd.to_numeric(df['total_amount'])
    
    # Filtrer les commandes valides/payées (comme on le faisait avec dbt)
    df_filtered = df[df['status'].isin(['confirmed', 'delivered', 'shipped'])]
    
    if df_filtered.empty:
        print("⚠️ Aucune commande avec le statut 'confirmed', 'delivered' ou 'shipped' trouvée.")
        return

    # Extraire uniquement la date (YYYY-MM-DD)
    df_filtered['sale_date'] = df_filtered['created_at'].dt.strftime('%Y-%m-%d')
    
    # 3. AGRÉGATION : Calcul des KPIs (Chiffre d'affaires, volume de ventes, panier moyen)
    daily_sales = df_filtered.groupby('sale_date').agg(
        nb_orders=('order_id', 'nunique'),
        total_revenue=('total_amount', 'sum'),
        avg_basket=('total_amount', 'mean')
    ).reset_index()
    
    # Arrondir proprement les valeurs financières
    daily_sales['total_revenue'] = daily_sales['total_revenue'].round(2)
    daily_sales['avg_basket'] = daily_sales['avg_basket'].round(2)
    
    # 4. CHARGEMENT (Load) : Réinsertion dans MongoDB dans une table dédiée à la BI
    # On vide l'ancienne collection pour écraser avec les données fraîches calculées
    db["analytics_daily_sales"].drop()
    
    # Transformation du DataFrame en dictionnaire pour MongoDB
    records = daily_sales.to_dict(orient='records')
    db["analytics_daily_sales"].insert_many(records)
    
    print(f"📥 [Succès] {len(records)} lignes agrégées injectées dans la collection 'analytics_daily_sales'.")

if __name__ == "__main__":
    # Pour simuler un traitement régulier en attendant Airflow, le script s'exécute toutes les 10 secondes
    print("🚀 Lancement du scheduler d'analyse Pandas. (Ctrl+C pour arrêter)")
    try:
        while True:
            run_transformations()
            print("😴 En attente pendant 10 secondes avant le prochain calcul...")
            time.sleep(10)
    except KeyboardInterrupt:
        print("\n🛑 Arrêt du script d'analyse Pandas. Bye!")