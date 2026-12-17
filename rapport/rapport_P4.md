# Partie 4 — Traitement du trafic en temps réel et optimisation

## 1. Objectif

Cette partie consiste à mettre en place un système de traitement
des données de trafic en temps réel simulé à l’aide de Spark
Structured Streaming.

Le système permet de recevoir les observations, de prédire
le volume du trafic à l’horizon H+1, de détecter les risques
de congestion et de générer des alertes automatiquement.

## 2. Technologies utilisées

- Python 3.11
- Java 17
- Apache Spark 4.0.1
- Spark Structured Streaming
- Spark MLlib
- SQLite
- Streamlit
- Pandas
- Plotly

## 3. Architecture du système

Le traitement repose sur les étapes suivantes :

1. Simulation des données à partir des fichiers CSV.
2. Dépôt automatique d’un fichier toutes les 5 secondes.
3. Lecture continue avec Spark Structured Streaming.
4. Préparation des variables temporelles.
5. Prédiction du volume de trafic avec Random Forest.
6. Classification du risque de congestion.
7. Génération des alertes.
8. Enregistrement des résultats dans SQLite.
9. Visualisation dynamique dans Streamlit.

## 4. Simulation du trafic

La simulation utilise 2 204 observations historiques comprises
entre le 1er juillet 2018 et le 30 septembre 2018.

Chaque fichier CSV représente une observation horaire.
Une heure simulée correspond à 5 secondes réelles.

Les fichiers sont déposés progressivement dans le répertoire
`data/streaming/input/`.

Le script `src/simulation.py` assure cette simulation.

## 5. Traitement avec Spark Structured Streaming

Le script `src/streaming.py` utilise Spark Structured Streaming
pour traiter les nouvelles observations sous forme de micro-batches.

Les principales fonctionnalités sont :

- Lecture continue avec readStream.
- Définition explicite du schéma des données.
- Traitement des micro-batches avec foreachBatch.
- Gestion des checkpoints.
- Reprise du traitement après interruption.
- Prévention des doublons.
- Enregistrement des statistiques de performance.

## 6. Prédiction et détection de congestion

Le modèle Random Forest développé dans la partie 2 est utilisé
pour prédire le volume du trafic à l’heure suivante.

Les seuils calculés dans la partie 3 permettent de déterminer
le niveau de risque de congestion.

| Niveau | Volume prédit (véhicules/h) |
|---|---|
| Low | V < 1 204 |
| Moderate | 1 204 ≤ V < 4 932 |
| High | 4 932 ≤ V < 5 822 |
| Very High | V ≥ 5 822 |

Une alerte est générée lorsque le niveau de risque est
High ou Very High.

## 7. Stockage des résultats

Les résultats sont enregistrés dans la base SQLite
`database/traffic.db`.

| Table | Description |
|---|---|
| live_traffic | Observations et prédictions |
| live_alerts | Alertes de congestion |
| stream_stats | Statistiques de performance |

## 8. Tableau de bord interactif

La page `pages/4_Real_Time_Monitoring.py` permet de suivre
l’évolution du trafic simulé.

Elle propose les fonctionnalités suivantes :

- Démarrage et arrêt de la simulation.
- Affichage du volume observé.
- Affichage de la prévision H+1.
- Affichage du risque de congestion.
- Visualisation des conditions météorologiques.
- Comparaison graphique des observations et prédictions.
- Consultation de l’historique.
- Consultation des alertes.
- Suivi de la latence et du débit.
- Actualisation automatique toutes les 5 secondes.

## 9. Tests de validation

Les tests ont été réalisés à l’aide du script
`tests/test_streaming.py`.

### 9.1. Résultats fonctionnels

| Indicateur | Résultat |
|---|---:|
| Fichiers CSV déposés | 155 |
| Messages traités | 155 |
| Observations uniques | 155 |
| Doublons | 0 |
| Messages en attente | 0 |
| Taux de traitement | 100 % |
| Alertes générées | 22 |
| Alertes attendues | 22 |
| Horaires de prédiction H+1 valides | 155 |
| Prédictions Random Forest | 155 |
| Prédictions par persistance | 0 |

### 9.2. Performances initiales

| Indicateur | Valeur |
|---|---:|
| Latence moyenne | 16,262 s |
| Latence minimale | 6,972 s |
| Latence maximale | 289,857 s |
| Latence P95 | 20,071 s |
| Débit global | 0,1328 msg/s |
| Temps de calcul moyen | 5,759 s |
| Nombre de micro-batches | 90 |
| Taille moyenne des lots | 1,72 |
| Taille maximale des lots | 4 |

La latence maximale importante est notamment liée à une
interruption du traitement suivie d’une reprise des deux
derniers fichiers en attente.

La commande suivante a permis de terminer leur traitement :

    python src/streaming.py --once

Les résultats confirment la capacité du système à reprendre
le traitement sans perte ni duplication des observations
sur cet essai.

## 10. Optimisation des performances

### 10.1. Techniques d’optimisation

Plusieurs optimisations ont été mises en place afin de
réduire la latence et d’améliorer le débit de traitement.

#### Gestion de l’historique en mémoire

Conservation des observations récentes sur une fenêtre
de 192 heures afin de limiter les lectures répétitives
des données historiques.

#### Optimisation des variables temporelles

Réduction des jointures Spark répétitives grâce au calcul
des variables retardées et des statistiques glissantes
à partir de l’historique en mémoire.

#### Optimisation des écritures SQLite

Regroupement des écritures dans une transaction unique
par micro-batch afin de réduire les opérations d’ouverture
et de validation des transactions.

#### Optimisation du déclenchement Spark

Réduction de l’intervalle de déclenchement du traitement
de 2 secondes à 1 seconde, tout en conservant une arrivée
des fichiers CSV toutes les 5 secondes.

#### Amélioration de l’arrêt du streaming

Traitement des fichiers disponibles avant l’arrêt du flux
et vérification des observations enregistrées.

### 10.2. Protocole expérimental

Une comparaison a été réalisée entre la version initiale
et la version optimisée sur le même ordinateur.

Les deux versions utilisent :

- Les mêmes 10 fichiers CSV.
- Le même modèle Random Forest.
- Les mêmes seuils de congestion.
- Le même intervalle de simulation de 5 secondes.
- Des environnements temporaires indépendants.

La commande utilisée est :

    python tests/comparer_streaming.py --n 10

### 10.3. Comparaison avant et après optimisation

| Indicateur | Avant | Après | Variation |
|---|---:|---:|---:|
| Messages traités | 10 | 10 | 0 % |
| Micro-batches | 10 | 10 | 0 % |
| Latence moyenne (s) | 6,608 | 3,209 | -51,44 % |
| Latence P95 (s) | 9,1514 | 4,2866 | -53,16 % |
| Calcul par message (s) | 3,0121 | 1,5127 | -49,78 % |
| Débit de calcul (msg/s) | 0,3320 | 0,6611 | +99,13 % |
| Débit global (msg/s) | 0,1985 | 0,2084 | +4,99 % |
| Alertes | 0 | 0 | Identique |

### 10.4. Interprétation des résultats

Les optimisations ont permis de réduire la latence moyenne
de 51,44 % et le temps de calcul par message de 49,78 %.

Le débit de calcul a presque doublé, passant de 0,3320
à 0,6611 message par seconde.

La latence P95 est passée de 9,1514 secondes à 4,2866
secondes, ce qui indique une amélioration des temps de
réponse sur les observations étudiées.

Le débit global reste proche du débit théorique d’arrivée
de 0,2 message par seconde, puisque la simulation dépose
un fichier toutes les 5 secondes.

Les prédictions, les heures cibles et les niveaux de risque
sont identiques avant et après optimisation.

Aucune alerte n’a été générée pendant cet essai comparatif,
car les volumes prédits étaient inférieurs au seuil de
congestion élevée.

Ces résultats restent limités à un échantillon de
10 observations. Des essais supplémentaires sur des flux
plus longs permettraient de confirmer leur stabilité.

Les résultats sont sauvegardés dans :

`results/comparaison_streaming_pc.csv`

## 11. Conclusion

Cette partie a permis de développer un système de traitement
du trafic en temps réel simulé intégrant Spark Structured
Streaming, un modèle prédictif Random Forest, une détection
des risques de congestion et un tableau de bord interactif.

Les tests fonctionnels ont confirmé le traitement des
155 observations sans doublon ni perte de données.

Les optimisations ont permis de réduire significativement
la latence observée et d’améliorer le débit de calcul tout
en conservant les mêmes prédictions sur l’échantillon comparé.

Le système constitue ainsi une solution fonctionnelle
de surveillance et d’anticipation du trafic routier.