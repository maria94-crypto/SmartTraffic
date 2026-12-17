# SmartTraffic — Intégration et démonstration

Copier les dossiers tests et rapport à côté de app.py et conserver les fichiers existants. Si un fichier porte déjà le même nom, comparer les versions avant de le remplacer. Cette livraison complète le projet P1–P4 optimisé. Elle ne contient ni les données ni les modèles.

## Contrôle dans Git Bash
Depuis le dossier qui contient app.py, arrêter le flux avant les contrôles.

```bash
source .venv/Scripts/activate
python -m pip check
python tests/verifier_equipe.py
git status -sb
git remote -v
git branch -avv
python -m streamlit run app.py
```

Le contrôle vérifie les références des pages, la syntaxe, la présence des notebooks et des métadonnées, les CSV et les fonctions SQLite. Il lit la base de démonstration si elle existe. La navigation réelle et le chargement Spark se testent dans le navigateur.

## Répétition à quatre
- [ ] P1 ouvre l’accueil, vérifie les 40 575 observations, filtre une semaine, compare le week-end et télécharge le CSV.
- [ ] P2 lance une prévision pour le 6 mars 2018 à 7 h, puis modifie la météo. Présenter le tableau des trois modèles et des deux références.
- [ ] P3 montre le coude et la silhouette. Expliquer pourquoi les alertes suivent les quantiles. Tester les limites 4 931 et 4 932 véh/h si le formulaire permet la saisie.
- [ ] P4 démarre le flux, suit les horodatages H+1, consulte les alertes et les performances. Arrêter puis reprendre. Après arrêt complet, relancer le contrôle et vérifier les totaux.
- [ ] Ensemble, vérifier le thème, la circulation entre les cinq écrans et le chargement des modèles. Confirmer l’accès aux données Kaggle et au dépôt pour chaque membre.

## Publication
Vérifier que la racine donnée par git rev-parse --show-toplevel correspond au projet. Si la branche locale est sans historique ou si aucun dépôt distant n’est configuré, cloner le dépôt commun dans un autre dossier et y transférer les modifications après comparaison. Ne pas écraser le travail des collègues. Exclure .venv, les secrets, traffic.db, input, les journaux et les checkpoints. Examiner git diff --cached avant le commit. Publier sur la branche de travail puis ouvrir une demande de fusion.

Le rapport synthétise les mesures Windows communiquées. Ajouter les noms des membres si la remise les demande. L’essai sur 155 messages précède les publications ultérieures dans la base locale.
