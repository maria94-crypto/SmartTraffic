# P4 · Optimisation du traitement en continu

## Installation

Arrêter le flux et fermer Streamlit. Conserver une copie de src/streaming.py et src/database.py hors du projet. Fusionner les dossiers de l’archive avec ceux qui contiennent app.py. Garder le projet au même chemin absolu, avec sa base, ses entrées et ses checkpoints. Déplacer un checkpoint local peut provoquer une erreur Wrong basePath. Ne pas exécuter le script de référence directement.

Depuis la racine du projet, dans Git Bash avec le même environnement que P4, lancer les commandes suivantes.

~~~bash
source .venv/Scripts/activate
python src/verifier_sqlite.py
python tests/comparer_streaming.py --n 10
python -m streamlit run app.py
~~~

Fermer le flux avant la comparaison. Les essais se déroulent l’un après l’autre avec deux copies temporaires, à cadence de cinq secondes. Les fichiers de la démonstration ne changent pas. Seul results/comparaison_streaming_pc.csv est créé ou remplacé après vérification de la parité. Le contrôle compare les dates, les volumes observés et prévus, les méthodes, les risques et les niveaux d’alerte. Si le test échoue, consulter les dernières lignes du terminal. Le port local 47641 doit être libre.

## Point de départ sur le poste Windows

Les 153 premières observations ont présenté une latence moyenne de 12,686 s. Deux enregistrements ont été ajoutés après une reprise manuelle. Les 155 heures sont distinctes et le nombre d’alertes est de 22. La moyenne de 16,262 s inclut l’attente des deux derniers fichiers pendant la pause. Elle ne sert pas de référence pour chiffrer le gain.

## Modifications

- Les volumes sont indexés par heure dans une fenêtre de 192 heures. Au redémarrage, seuls les retards nécessaires sont relus à partir des CSV déposés. Les heures manquantes restent absentes.
- Les cinq retards, les moyennes glissantes et l’écart-type échantillonnal sont calculés dans le processus pilote pour les nouvelles lignes. Cela évite cinq jointures Spark sur de très petits lots. Spark conserve la lecture du flux, les variables calendaires de P2 et la prédiction du pipeline Random Forest. Ce choix est adapté à un axe et à de petits lots locaux.
- Les écritures du lot partagent une transaction SQLite. La latence correspond au délai depuis le dépôt jusqu’à l’insertion de la ligne, avant validation finale de la transaction.
- Spark vérifie la source chaque seconde. La publication conserve une cadence de cinq secondes.
- Après arrêt de la simulation, la requête termine les lots disponibles puis compare les heures déposées avec les observations et statistiques. S’il reste des heures, une requête availableNow tente de les récupérer depuis le checkpoint. Une différence persistante est signalée dans le journal.

## Mesures exploratoires sous Linux

Sur les six premières heures simulées, avec un fichier toutes les cinq secondes, la latence moyenne est passée de 2,811 à 1,824 s. Le temps de calcul cumulé divisé par le nombre de messages est passé de 1,884 à 1,175 s. Le débit global est resté proche de la cadence de publication, de 0,225 à 0,221 message par seconde. Les essais sont courts, avec une charge machine variable. Ces valeurs ne mesurent pas le gain sur le poste Windows.

Un contrôle distinct sur 155 heures a confirmé la concordance des prévisions et des 22 alertes avec une exécution chronologique du code initial. Lors d’un autre essai accéléré avec des dépôts quasi simultanés, la version initiale a utilisé la persistance pour 121 lignes. Le nouveau traitement récupère les volumes aux heures exactes déjà déposées. Les 155 lignes ont alors utilisé Random Forest. Ce scénario artificiel est exclu de la comparaison de latence.
