# TD3 - Processus d'Evaluation des Demandes de Pret en Microservices

## M2 Datascale - UVSQ | Gestion de Processus Metiers

---

## Description

Ce projet implemente un processus metier de gestion des demandes de pret immobilier
en utilisant une architecture microservices avec :

- **FastAPI** pour les API REST
- **RabbitMQ** pour la communication inter-services (file de messages)
- **Celery** pour les taches asynchrones
- **WebSocket + SSE** pour les notifications en temps reel
- **Docker Compose** pour l'orchestration

---

## Architecture du systeme

```
Client (Dashboard)
    |
    v
loan_service ──> [RabbitMQ: loan_created] ──> credit_service
                                                    |
                                              (Celery Worker)
                                                    |
                                              [RabbitMQ: credit_checked]
                                                    |
                                                    v
                                              property_service
                                                    |
                                              (Celery Worker)
                                                    |
                                              [RabbitMQ: property_evaluated]
                                                    |
                                                    v
                                              decision_service
                                                    |
                                              [RabbitMQ: loan_updates]
                                                    |
                                                    v
                                          notification_service
                                                    |
                                              WebSocket / SSE
                                                    |
                                                    v
                                                Dashboard
```

---

## Microservices

| Service | Port | Role |
|---------|------|------|
| **loan_service** | 8001 | Creation des demandes de pret |
| **credit_service** | 8002 | Verification du score de credit |
| **property_service** | 8003 | Evaluation du bien immobilier |
| **decision_service** | 8004 | Decision (approuve / refuse) |
| **notification_service** | 8005 | Notifications temps reel + Dashboard |
| **celery_worker** | - | Execution des taches asynchrones |
| **rabbitmq** | 5672 / 15672 | Broker de messages |

---

## Technologies utilisees

| Technologie | Usage |
|-------------|-------|
| Python 3.11 | Langage principal |
| FastAPI | Framework API REST |
| RabbitMQ | File de messages (broker) |
| Celery | Taches asynchrones |
| Pika | Client Python pour RabbitMQ |
| WebSocket | Notifications temps reel |
| SSE | Server-Sent Events (alternatif) |
| Docker + Docker Compose | Conteneurisation |

---

## Structure du projet

```
Projet_final/
├── docker-compose.yml          # Orchestration des services
├── README.md                   # Documentation
│
├── loan_service/               # Service de demandes de pret
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── credit_service/             # Service de verification du credit
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── property_service/           # Service d'evaluation du bien
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── decision_service/           # Service de decision
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── notification_service/       # Service de notification
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py
│   └── static/
│       └── dashboard.html
│
└── celery_worker/              # Worker Celery
    ├── Dockerfile
    ├── requirements.txt
    ├── celery_app.py
    └── tasks.py
```

---

## Comment lancer le projet

### Prerequis

- **Docker** et **Docker Compose** installes

### Lancement

```bash
# Se placer dans le dossier du projet
cd Projet_final

# Construire et lancer tous les services
docker-compose up --build
```

### Arreter les services

```bash
docker-compose down
```

---

## Utilisation

### 1. Dashboard (interface web)

Ouvrir dans le navigateur :

```
http://localhost:8005
```

Le dashboard permet de :
- Creer une demande de pret via le formulaire
- Voir les mises a jour en temps reel (WebSocket)

### 2. API REST (Swagger)

Chaque service expose sa documentation Swagger :

| Service | Swagger URL |
|---------|-------------|
| Loan Service | http://localhost:8001/docs |
| Credit Service | http://localhost:8002/docs |
| Property Service | http://localhost:8003/docs |
| Decision Service | http://localhost:8004/docs |
| Notification Service | http://localhost:8005/docs |

### 3. RabbitMQ Management

```
http://localhost:15672
Login : guest / guest
```

### 4. Creer un pret via curl

```bash
curl -X POST http://localhost:8001/loan \
  -H "Content-Type: application/json" \
  -d '{"client_name": "Jean Dupont", "loan_amount": 250000, "property_address": "45 rue de Versailles"}'
```

### 5. Consulter les prets

```bash
curl http://localhost:8001/loans
```

### 6. Consulter les notifications

```bash
curl http://localhost:8005/notifications
```

---

## Flux des evenements

1. **POST /loan** → `loan_service` cree la demande
2. `loan_service` publie `loan_created` dans RabbitMQ
3. `credit_service` consomme `loan_created` → lance tache Celery
4. **Celery Worker** execute `check_credit` (simule 3s) → publie `credit_checked`
5. `property_service` consomme `credit_checked` → lance tache Celery
6. **Celery Worker** execute `evaluate_property` (simule 3s) → publie `property_evaluated`
7. `decision_service` consomme `property_evaluated` → applique la regle de decision
8. `decision_service` publie le resultat dans `loan_updates`
9. `notification_service` consomme `loan_updates` → envoie via WebSocket au Dashboard

---

## Regle de decision

```
SI credit_score > 600 ET property_value > loan_amount
    → APPROUVE
SINON
    → REFUSE
```

---

## Gestion des erreurs (Compensation)

Si l'evaluation du bien echoue (simule aleatoirement a 10%) :
- La tache Celery capture l'erreur
- Un message de compensation est envoye
- Le pret est automatiquement rejete
- Le dashboard est notifie de l'erreur

---

## Taches Celery

| Tache | Description | Duree simulee |
|-------|-------------|---------------|
| `check_credit` | Verification du score de credit | 3 secondes |
| `evaluate_property` | Evaluation du bien immobilier | 3 secondes |
| `generate_repayment_schedule` | Calendrier de remboursement | 2 secondes |

---

## Endpoints API

### Loan Service (port 8001)

| Methode | Endpoint | Description |
|---------|----------|-------------|
| POST | /loan | Creer une demande de pret |
| GET | /loan/{id} | Consulter un pret |
| GET | /loans | Lister tous les prets |

### Decision Service (port 8004)

| Methode | Endpoint | Description |
|---------|----------|-------------|
| GET | /decision/{id} | Consulter la decision |

### Notification Service (port 8005)

| Methode | Endpoint | Description |
|---------|----------|-------------|
| GET | / | Dashboard HTML |
| GET | /notifications | Liste des notifications |
| WS | /ws/updates | WebSocket temps reel |
| GET | /sse/updates | Server-Sent Events |

---

## Choix techniques

1. **FastAPI** : framework simple, auto-generation de Swagger, support WebSocket natif
2. **RabbitMQ** : broker de messages fiable, files durables pour la persistance
3. **Celery** : execution asynchrone des taches lourdes (credit, evaluation)
4. **Pika** : client Python pour publier/consommer des messages RabbitMQ
5. **Docker Compose** : permet de lancer tous les services en une seule commande
6. **Stockage en memoire** : simple dict Python (pas de base de donnees pour simplifier)

---

## Problemes potentiels et solutions

| Probleme | Solution |
|----------|----------|
| RabbitMQ pas encore pret au demarrage | Retry avec boucle (10 tentatives, 5s entre chaque) |
| Message perdu en cas de panne | Files durables + messages persistants (delivery_mode=2) |
| Echec d'une etape | Mecanisme de compensation (rejet automatique) |
| Connexion WebSocket perdue | Reconnexion automatique cote client (3s) |

---

## Test example

Creer un pret :

```bash
curl -X POST http://localhost:8001/loan \
  -H "Content-Type: application/json" \
  -d '{"client_name": "Jean Dupont", "loan_amount": 200000, "property_address": "45 rue de Versailles"}'
```

Attendre ~7 secondes (taches Celery), puis verifier les notifications :

```bash
curl http://localhost:8005/notifications
```

Resultat attendu : le pret passe par les etapes `created` → `credit_checked` → `property_evaluated` → `decided` (approved ou rejected).

Ouvrir le dashboard pour voir le resultat en temps reel :

```
http://localhost:8005
```

---

## Choix techniques et problemes rencontres

### Choix techniques

Ce projet a ete realise en utilisant une architecture **microservices**. Chaque etape du processus d'evaluation d'une demande de pret est geree par un service independant. Cette approche permet de separer les responsabilites et de rendre le systeme plus modulaire et plus facile a maintenir.

Le framework **FastAPI** a ete choisi pour implementer les microservices car il est simple a utiliser et permet de generer automatiquement une documentation d'API avec **Swagger/OpenAPI**.

La communication entre les services est assuree par **RabbitMQ**, utilise comme broker de messages. Les services echangent des evenements (par exemple `loan_created`, `credit_checked`, `property_evaluated`) afin de declencher les etapes suivantes du processus. Cette architecture orientee evenements permet de **decoupler les services**.

Certaines operations pouvant etre longues, comme la verification du score de credit ou l'evaluation du bien immobilier, ont ete implementees sous forme de **taches asynchrones avec Celery**. Cela permet d'executer ces traitements en arriere-plan sans bloquer les services API.

Le projet utilise egalement **Docker et Docker Compose** afin de lancer facilement l'ensemble des services dans un environnement coherent et reproductible.

Enfin, un systeme de **notifications en temps reel** a ete implemente dans le service de notification grace aux **WebSockets** et aux **Server-Sent Events (SSE)**. Cela permet au tableau de bord d'afficher instantanement les mises a jour de l'etat des demandes de pret.

### Problemes rencontres

L'une des principales difficultes rencontrees a ete la mise en place correcte de la communication entre les microservices via RabbitMQ. Dans certains cas, les messages n'etaient pas consommes car les files n'etaient pas correctement declarees ou les consommateurs n'etaient pas encore actifs au demarrage. Ce probleme a ete resolu avec un mecanisme de retry (10 tentatives, 5 secondes entre chaque).

La configuration de Celery a egalement demande plusieurs tests afin de s'assurer que les taches asynchrones etaient correctement executees par le worker et que les evenements correspondants etaient bien publies dans RabbitMQ.

Un autre point important a ete de verifier que la chaine de traitement du processus metier fonctionnait correctement dans l'ordre attendu : creation de la demande, verification du credit, evaluation du bien, puis prise de decision finale.

Enfin, la gestion de la **compensation en cas d'erreur** a necessite une attention particuliere : si l'evaluation du bien echoue, le systeme doit automatiquement rejeter le pret et notifier le client.

Ces problemes ont ete resolus en ajustant la configuration des files de messages, en verifiant les logs des services et en testant plusieurs fois le pipeline complet avec des requetes HTTP.
