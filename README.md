# max-stats

Les disponibilité de places [MAXJEUNE](https://ressources.data.sncf.com/explore/dataset/tgvmax/information/) dans les 30 jours sont 
renouvellées tous les jours par la SNCF MAIS les anciennes données ne sont pas accessibles.
Ce dépot sauvegarde les [données](https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/tgvmax/exports/csv) tous les jours à **22h22**.
 
Ce jeu de données archive **<span id="n_requested_days">791</span> jours** de requêtes du **<span id="requests_start">2024-09-26</span>** au **<span id="requests_end">2026-12-01</span>**. Il manque **<span id="n_missing_days">6</span> jours**. 

![Graphique du nombre de trajets disponibles en MAXJEUNE en fonction de la date de réservation, et carte du réseau parcouru par ces trajets (épaisseur selon le logarithme du nombre de circulations sur chaque voie)](assets/n_available_trips.svg)

## Rapport interactif

Le [rapport MAXJEUNE](https://grodino.github.io/max-stats/) présente les meilleurs jours pour réserver par liaison et les groupes de services. GitHub Pages redirige cette adresse vers le domaine `godinot.xyz`.
Pour le régénérer, lancer `uv run main.py download-aux` si les données auxiliaires sont absentes, puis exécuter la commande suivante.

```bash
uv run main.py best-time-page
```

Créer un commit avec `assets/best_time_page.html` et pousser la modification sur `main` pour déclencher la publication. La source de publication dans **Paramètres → Pages** est **GitHub Actions**.

## Format

Les données sont téléchargées au format csv, transformées au format parquet, puis enregistrées dans le dossier `data/maxjeune`.
La description des champs de données est consultable sur la [page](https://ressources.data.sncf.com/explore/dataset/tgvmax/information/) du jeu de données.

Chaque jour les données sont sauvegardées dans le fichier `data/maxjeune/{YYYY-MM-DD}.parquet`, nommé d'après la date (UTC) de la requête.
Si plusieurs requêtes ont lieu le même jour (par exemple quand le téléchargement de la veille est retardé après minuit), les fichiers suivants sont suffixés : `{YYYY-MM-DD}_2.parquet`, etc.

## Réutilisation 
Les données sont produites par la SNCF, la licence est indiquée sur la [page](https://ressources.data.sncf.com/explore/dataset/tgvmax/information/) du jeu de données.
Vous en faites ce que vous voulez.

## Nettoyage & conventions
Un certain nombre de lignes concernent des trains vers l'étranger ou des autocars, d'autres sont mises à jour au cours du mois précédent leur départ et d'autres n'ont tout simplement pas de nom d'origine/destination. Toutes ces lignes sont filtrées (`scope_filters`) avec les critères suivants :
```python
pl.col(name) != "TBD",
pl.col(name) != "",
pl.col(axe) != "AUTOCAR SNCF",
pl.col(axe) != "INTERNATIONAL",
``` 

- Un *trajet* ([`TRIP`](max_stats/utils.py#L30)) est identifié par la clef `(origine_iata, destination_iata, date, heure_depart)`. Une fois réunies les lignes des différentes voitures et des trains couplés (plusieurs `train_no`), le trajet a une place MAXJEUNE si l'une de ses lignes en a une.
- Un *service*  ([`SERVICE`](max_stats/utils.py#L31)) est identifié par la clef `(origine_iata, destination_iata, jour de la semaine, heure_depart)`
- Une *liaison* ([`LEG`](max_stats/utils.py#L32)) est identifiée par la clef `(origine_iata, destination_iata)`.

## TODO

- [x] Convertir les anciennes données en format parquet
- [x] Retirer les artefacts de scrapy dans les anciennes données (colonnes "_key" et "_type")
- [x] Ajouter les anciennes données dans le dépot
- [ ] Ajouter un calcul de différences avec le jour précédent dans `download-maxjeune` pour que la CI échoue si on retélécharge les mêmes données
- [x] Automatiquement mettre à jour le readme avec le nombre de jours scrapés et le nombre de jours maquants
- [ ] Automatiquement mettre à jour le readme avec un graphe qui indique le nombre de trajets disponibles dans les 30 prochains jours pour chaque jour de requête (si facile, sous forme de carte animée ?).
