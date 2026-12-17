# SmartTraffic • Estimation du risque de congestion

## Méthode

Le trafic horaire sur l’I-94 est décrit par 40 575 observations. Les seuils exacts calculés sur les 25 329 heures d’entraînement sont de 1 204, 4 932 et 5 822 véhicules par heure. Les valeurs égales à une borne sont affectées au niveau supérieur. Une alerte est émise à partir de 4 932 véhicules par heure. Ces niveaux décrivent un volume relatif. Sans mesure de vitesse ou de durée de trajet, ils ne permettent pas de confirmer un embouteillage.

## Comparaison des méthodes

Nous regroupons les observations selon le seul volume horaire pour comparer K-Means et les quantiles sur la même variable. Deux heures de même volume sont donc traitées de la même façon, quel que soit le jour. Cette approche ne permet pas de différencier les profils hebdomadaires.

Après standardisation sur les 25 329 heures d’entraînement, Spark ML a ajusté sept modèles avec la graine 42. L’inertie mesure la somme des distances au carré aux centres sur l’entraînement. La silhouette utilise la distance euclidienne au carré sur les 8 713 heures de validation. Nous retenons la meilleure silhouette de validation et utilisons le coude comme indication complémentaire.

| K | Inertie sur l’entraînement | Silhouette sur la validation |
|---|---:|---:|
| 2 | 5801,91 | 0,8048 |
| 3 | 2369,23 | 0,7966 |
| 4 | 1226,62 | 0,7813 |
| 5 | 865,28 | 0,7574 |
| 6 | 605,08 | 0,7334 |
| 7 | 451,43 | 0,7185 |
| 8 | 362,10 | 0,7117 |

![Inertie et silhouette pour sept valeurs de K](../reports/figures/p3_selection_k.png)

Le coude estimé se situe à **K = 4**. Il correspond au plus grand écart sous la droite reliant les deux extrémités de la courbe après normalisation des axes. Cette estimation dépend de la plage de K explorée. La silhouette maximale de **0.8048** conduit à retenir **K = 2**. Les critères répondent à deux questions distinctes. Le coude indique où le gain de compacité ralentit. La silhouette privilégie les groupes les mieux séparés sur les données de validation.

Sur les 4 329 heures de test, sa silhouette est de 0.8037. Les centres exprimés en véhicules par heure et leur classe sont 1428 (Moderate), 4921 (Moderate). Les deux centres relèvent de la tranche modérée. Pour comparer les deux méthodes, nous opposons donc le groupe au centre le plus haut aux autres groupes et les volumes supérieurs ou égaux à Q75 aux volumes inférieurs. L’accord binaire atteint 72.67 %. La division en deux groupes ne distingue pas les quatre degrés de risque. Nous conservons donc les quantiles pour les alertes et réservons K-Means à l’analyse exploratoire.

## Risque observé et prévisions à H+1

Sur les 4260 prévisions disponibles, soit 98.4% des heures de test, le niveau issu du volume prévu correspond au niveau issu du volume observé dans 91.29% des cas. La jointure utilise l’heure cible, vérifiée à H+1. Les heures sans prévision sont exclues. Une des 4 261 prévisions vise le 1er juillet à minuit et appartient donc au streaming. Cette comparaison évalue la reproduction des classes de volume.

Sur l’ensemble de la série, 10330 observations atteignent Q75. Le taux le plus élevé par heure est observé à 16 h (70.4%). La page 3 donne la répartition par jour et par heure.

## Stockage et reprise

Les tables traffic et alerts conservent les saisies manuelles. Les tables live_traffic et live_alerts isolent le flux. Les prévisions et les alertes associées sont insérées dans une même transaction. Chaque heure ne peut être stockée qu’une fois pour cet axe. En cas de reprise, une deuxième insertion pour la même heure conserve la première observation. Le test SQLite utilise une base temporaire et vérifie aussi le passage à minuit.
