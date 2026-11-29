# TP3 — Communication événementielle avec Kafka

## Partie projet — Philosophes gâtés

Ce scénario lance Eureka, cinq instances indépendantes de philosophes et un
moniteur avec tableau de bord :

```bash
docker compose -f docker-compose.philosophes.yml up --build -d
docker compose -f docker-compose.philosophes.yml logs -f philosopher-p1 philosopher-monitor
```

Les états visibles sont `THINKING`, `HUNGRY`, `EATING` et `DONE`. Chaque
événement contient l'horloge logique locale du philosophe :

- Eureka : http://localhost:8761
- Tableau de bord : http://localhost:8090/monitor/dashboard
- Historique : http://localhost:8090/monitor/events
- États P1 à P5 : http://localhost:8091/philosopher/status à
  http://localhost:8095/philosopher/status

L'historique est regroupé par philosophe et les événements de chacun sont triés
chronologiquement, du plus ancien au plus récent.

## Partie 2 — Philosophes supervisés

Le même scénario Docker lance aussi `supervisor-service` sur le port 8096. Le
superviseur suit les propriétaires des cinq fourchettes et expose leur état sur
http://localhost:8096/supervisor/forks. Chaque philosophe demande d'abord la
fourchette portant son numéro, puis la suivante (P5 reprend la fourchette 1).
Après le repas, il restitue les deux fourchettes.
Chaque tentative et son résultat (`REQUEST_FORK`, `FORK_UNAVAILABLE`,
`FORK_ACQUIRED`, `FORK_RELEASED`, etc.) apparaissent dans l'historique du
moniteur, dans les champs `action` et `fork` de chaque événement. L'état
courant du philosophe reste dans le champ `state`.

Cette version est volontairement naïve : le superviseur attribue les
fourchettes individuellement et ne réserve pas les deux ensemble. Plusieurs
philosophes peuvent donc garder chacun une fourchette en attendant l'autre
(interblocage). La partie de tests de l'énoncé n'est pas incluse.

Les philosophes n'utilisent aucune fourchette ni autre ressource partagée :
ils peuvent donc être dans l'état `EATING` simultanément.

```bash
docker compose -f docker-compose.philosophes.yml down
```

Les trois services sont des instances indépendantes de la même application,
configurées par `APP_ROLE`. Le service `commandes` expose l'API REST et publie
les événements `CommandeEvent` dans le topic `commandes-creees`. Les services
`clients` et `statistiques` consomment ce topic sans appel REST entre eux.

```text
Client HTTP
    |
    v POST /commandes
[commandes :8080] -- produit --> [Kafka :9092 / commandes-creees]
                                      |                  |
                                  consomme           consomme
                                      v                  v
                              [clients :8081]   [statistiques :8082]
```

Le topic comporte trois partitions. La clé Kafka est l'identifiant du client :
les commandes d'un même client restent donc dans la même partition, tandis que
les partitions peuvent être réparties entre les instances d'un même groupe.

## Démarrer l'infrastructure

Docker Compose construit le service puis lance Kafka en mode KRaft et les trois
rôles applicatifs. Les services se connectent à Kafka sur le réseau Docker ;
les outils lancés depuis l'hôte peuvent se connecter à `localhost:29092` :

```bash
docker compose up --build -d
docker compose ps
docker compose logs -f commandes clients statistiques
```

Créer une commande (le service génère son identifiant et sa date) :

```bash
curl -X POST http://localhost:8080/commandes \
  -H 'Content-Type: application/json' \
  -d '{"client_id":2,"produit":"PC","montant":1200}'
```

Le service répond `202 Accepted` après l'acquittement de Kafka. L'événement
JSON publié contient `commande_id`, `client_id`, `produit`, `montant` et
`date_creation`. Vérifier les résultats :

```bash
curl http://localhost:8081/clients/commandes
curl http://localhost:8082/statistiques
```

Pour envoyer les trois commandes d'exemple automatiquement depuis un conteneur
ponctuel (une seule exécution, pas à chaque démarrage) :

```bash
docker compose --profile demo run --rm demo-commandes
```

Le résultat des `POST` s'affiche dans le terminal. Consulte ensuite les deux
endpoints ci-dessus pour vérifier les agrégations.

Pour observer le flux brut dans Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic commandes-creees \
  --from-beginning
```

Le consommateur clients affiche chaque commande et le total par client dans ses
logs. Le service statistiques calcule le nombre de commandes par produit et le
chiffre d'affaires par mois UTC. Ces agrégats sont conservés en mémoire et
repartent de zéro si le conteneur applicatif est recréé.

## Observer les consommateurs

Arrêter puis relancer le consommateur clients tout en continuant à créer des
commandes :

```bash
docker compose stop clients
# Créer des commandes avec le curl ci-dessus
docker compose start clients
```

Kafka conserve les événements non acquittés et le groupe `clients-group`
reprend à son dernier offset validé. Les agrégats du processus étant en mémoire,
le compteur affiché après un redémarrage ne comprend que les événements traités
depuis ce démarrage.
Un nouveau groupe démarre au début du topic (`earliest`).

Pour tester la distribution dans un seul groupe, démarrer une deuxième instance
clients avec le même `SPRING_KAFKA_CONSUMER_GROUP_ID=clients-group` :

```bash
docker compose --profile scaling up --build -d clients-worker
```

Les instances se répartissent les partitions ; un événement n'est traité que par
une instance du groupe. Les consommateurs clients et statistiques sont dans des
groupes différents : chacun reçoit tous les événements et gère ses propres
offsets.

## Limites de l'exercice

La partie 1.9 demande de reprendre des versions centralisée et distribuée des
philosophes, mais ces implémentations ne sont pas présentes dans le dépôt
fourni. Le code ici couvre le scénario commandes/clients/statistiques des
sections 1.1 à 1.8 ; les compteurs d'agrégation sont en mémoire et ne sont pas
un stockage de production.

Arrêter l'ensemble avec `docker compose down`.
