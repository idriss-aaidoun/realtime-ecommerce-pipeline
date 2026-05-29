# 🛒 Pipeline de Données E-Commerce en Temps Réel & Batch Analytics

## 📝 Présentation du Projet
Ce projet a été réalisé dans un cadre académique pour le module **Big Data**. L'objectif est de concevoir, développer et déployer une architecture de données complète (End-to-End) capable de gérer les problématiques du e-commerce moderne : capture des flux d'activités en temps réel, stockage scalable, transformation analytique par batch et restitution décisionnelle (Business Intelligence).

L'application simule l'activité d'une plateforme e-commerce générant en continu des données sur les clients, les produits, les commandes et les comportements de navigation des utilisateurs.

---

## 🏗️ Architecture Technique (Modern Data Stack)

L'architecture repose sur le paradigme **ELT (Extract, Load, Transform)** et s'articule autour de 5 briques fondamentales :

┌──────────────────┐      ┌───────────────┐      ┌───────────────┐
│  Faker Service   │ ───> │ Apache Kafka  │ ───> │ MongoDB       │ (Data Lake Brut)
└──────────────────┘      └───────────────┘      └───────────────┘
│
▼
┌──────────────────┐      ┌───────────────┐      ┌───────────────┐
│     Metabase     │ <─── │    MongoDB    │ <─── │ Script Pandas │ (Data Marts/Clean)
└──────────────────┘      │  (analytics)  │      └───────────────┘
└───────────────┘


1. **Génération (Source) :** Un service Python utilisant la librairie `Faker` simule des transactions et des événements utilisateurs réalistes (ajouts au panier, vues de produits, etc.).
2. **Message Broker (Ingestion) :** `Apache Kafka` et `Zookeeper` gèrent le transport des événements en temps réel via un système de publication/abonnement (Publish/Subscribe) distribué sur plusieurs topics.
3. **Data Lake (Stockage Brut) :** Un cluster `MongoDB` (NoSQL) fait office de zone d'atterrissage. Un script *Consumer* Kafka écoute les flux en continu et insère les documents JSON bruts dans leurs collections respectives.
4. **Data Transformation (Analytics) :** Un moteur `Pandas` extrait périodiquement la donnée brute de MongoDB, applique des règles de nettoyage (Data Cleansing), filtre les statuts de commandes valides et calcule les indicateurs clés de performance (KPIs). Le résultat est poussé dans une collection dédiée aux analyses (`analytics_daily_sales`).
5. **Business Intelligence (Restitution) :** `Metabase` est connecté directement au Data Mart MongoDB pour matérialiser les données sous forme de graphiques et de dashboards dynamiques.

---

## 📊 Indicateurs Clés de Performance (KPIs) Calculés
Le script de transformation Pandas agrège les données au niveau journalier pour fournir une vision claire du business :
- **Volume de ventes (`nb_orders`) :** Nombre unique de commandes confirmées, expédiées ou livrées par jour.
- **Chiffre d'affaires global (`total_revenue`) :** Somme cumulée des montants des ventes valides.
- **Panier Moyen (`avg_basket`) :** Valeur financière moyenne dépensée par un client par transaction.

---

## 📂 Structure du Projet
```text
.
├── data/                         # Dossier local (ignoré par Git) contenant les exports CSV
├── faker_service/                # Micro-service de génération de données
│   ├── Dockerfile                # Recette de build de l'image du générateur
│   ├── generator.py              # Script de génération Faker -> Kafka + CSV
│   └── requirements.txt          # Dépendances du générateur (faker, kafka-python)
├── pandas_analytics/             # Couche de transformation et d'analyse
│   └── transform.py              # Pipeline Pandas d'extraction, calcul et réimportation
├── consumer.py                   # Consumer Kafka multi-topics vers MongoDB
├── docker-compose.yml            # Orchestration des conteneurs (Kafka, Mongo, Metabase...)
├── .gitignore                    # Fichiers et dossiers exclus du dépôt GitHub
└── README.md                     # Documentation du projet (ce fichier)
🚀 Instructions d'Installation et de Lancement
Prerequis
Docker & Docker Desktop installés sur la machine.

Python 3.11+ avec un environnement virtuel configuré.

1. Démarrer l'infrastructure Docker
Placez-vous à la racine du projet et lancez tous les services (Zookeeper, Kafka, MongoDB, le Générateur et Metabase) en tâche de fond :

Bash
docker compose up -d
Vérifiez que tous les conteneurs tournent correctement avec la commande docker compose ps.

2. Lancer le Consumer Kafka
Le consumer doit tourner en continu pour alimenter le Data Lake MongoDB depuis les flux Kafka. Dans un terminal avec votre environnement virtuel activé :

Bash
python consumer.py
3. Exécuter le pipeline d'analyse Pandas
Dans un second terminal, démarrez le scheduler d'analyse Pandas. Ce script simule un traitement par batch régulier (toutes les 10 secondes) :

Bash
cd pandas_analytics
python transform.py
4. Visualisation sur Metabase
Ouvrez votre navigateur et rendez-vous sur http://localhost:3000.

Créez votre compte administrateur initial.

Lors de l'étape de connexion à la base de données, sélectionnez MongoDB et saisissez les paramètres suivants :

Nom d'affichage : E-Commerce Data Mart

Hôte (Host) : mongodb (nom du service dans le réseau Docker)

Port : 27017

Nom de la base : ecommerce

Nom d'utilisateur : admin

Mot de passe : secret

Base de données d'authentification : admin

Explorez la collection analytics_daily_sales et créez votre Dashboard !

🛠️ Bonnes pratiques de Production appliquées
Séparation des environnements : Utilisation de variables d'environnement (os.getenv) pour la configuration des hôtes et des ports.

Robustesse des connexions : Implémentation de mécanismes de reconnexion automatique (Retry pattern) dans le producteur Kafka au cas où le broker mettrait du temps à démarrer.

Nettoyage Git : Configuration stricte du fichier .gitignore pour éviter le commit de données volumineuses locales (.db, .csv, .duckdb) ou d'environnements virtuels (.venv/).