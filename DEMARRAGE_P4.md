# Lancer SmartTraffic sur Windows

Ouvrir le dossier contenant app.py dans VS Code. Utiliser le terminal Git Bash et l’environnement Python déjà configuré pour les pages 1 à 3. Sur un nouveau poste, installer Python, Java 17 ou 21 et les composants Windows demandés par src/preprocessing.py, puis lancer python -m venv .venv avant les commandes suivantes.

~~~bash
source .venv/Scripts/activate
python -m pip install -r requirements.txt
python src/verifier_sqlite.py --init
python src/simulation.py --check
python -m streamlit run app.py
~~~

1. Ouvrir Real-Time Monitoring et cliquer sur Démarrer. Le premier résultat arrive après le chargement de Spark et du modèle. Le bouton lance à la fois la lecture et la publication des fichiers.
2. Vérifier que le nombre de messages augmente. L’heure de la prévision est décalée d’une heure sur le graphique. Le premier jour simulé est un dimanche. Les premières alertes peuvent prendre quelques minutes.
3. Cliquer sur Arrêter et attendre la fin des lots déjà déposés. Pour reprendre, cliquer de nouveau sur Démarrer. Garder ensemble la base, les fichiers input et les checkpoints. Arrêter le flux avant de fermer le navigateur ou le terminal, car Spark travaille dans un processus séparé.
4. Si le démarrage échoue, ouvrir Journal Spark. Vérifier Java, HADOOP_HOME, les fichiers natifs du projet et la disponibilité du port local 47641. Ne pas lancer deux traitements à la fois.

Les dossiers data/streaming/input et data/streaming/checkpoints sont créés automatiquement au premier lancement. Aucune copie manuelle des CSV n’est nécessaire. Ne pas modifier les fichiers déjà publiés.

## Tests facultatifs sans interface

Arrêter le flux avant ces commandes. La première publie trois nouvelles observations et termine après traitement. La seconde traite uniquement les fichiers déjà présents et encore inconnus du checkpoint.

~~~bash
python src/streaming.py --limit 3
python src/streaming.py --once
~~~

Le notebook 04 vérifie la reprise dans un espace temporaire et ne modifie pas la base utilisée par le tableau de bord. Son exécution est facultative pour lancer l’interface.
