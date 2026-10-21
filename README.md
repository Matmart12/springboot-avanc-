# TP1 — Micro-service Spring Boot et Docker

## Lancer le service

```bash
mvn spring-boot:run
curl "http://localhost:8080/hello?name=Alex"
```

Sans paramètre `name`, `/hello` répond `Hello World!`.

Pour lancer une seconde instance en local, dans un autre terminal :

```bash
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
```

Un seul processus peut écouter sur un port donné à la fois. Deux instances
locales ne peuvent donc pas utiliser simultanément `8080` ; la seconde échoue
avec une erreur de type « address already in use ». En utilisant `8081`, les
deux instances exécutent le même code du micro-service, mais sont deux
processus indépendants. Le port identifie le point d'entrée réseau auquel le
client se connecte.

## Docker

Construire l'image et démarrer deux conteneurs :

```bash
docker build -t hello-service .
docker run --rm -p 8080:8080 hello-service
docker run --rm -p 8081:8080 hello-service
```

Le premier nombre de `-p hôte:conteneur` est le port de la machine hôte ; le
second est le port d'écoute dans le conteneur. Ainsi `8081:8080` rend le
service accessible sur `localhost:8081` tout en le laissant écouter sur `8080`
dans le conteneur. Chaque conteneur possède son propre réseau isolé, donc les
deux peuvent écouter sur le même port interne. Les deux ports hôte doivent,
eux, être distincts.

Tester les instances avec `curl "http://localhost:8080/hello?name=Alice"` et
`curl "http://localhost:8081/hello?name=Bob"`.
