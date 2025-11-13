# pBanking-classifierService

## Prerequisites

- Python 3.11+
- PostgreSQL instance used by the backend (credentials exported as `DB_URL`, `DB_USERNAME`, `DB_PASSWORD`)
- Kafka broker reachable from this service (e.g. the same docker-compose stack the backend uses)

Install dependencies:

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

> Tip: re-use the backend's `.env` file by copying or symlinking it into this directory so both services point at the same database credentials.

## Configuration

Add the following Kafka-related variables to your `.env` (all values have safe defaults):

| Variable | Description | Default |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Comma-separated list of Kafka brokers | `localhost:9092` |
| `KAFKA_TRANSACTIONS_TOPIC` | Topic the Spring backend publishes labeled transactions to | `transactions.manual` |
| `KAFKA_CONSUMER_GROUP` | Consumer group id for this service | `classifier-service` |

## Health-check

After the environment variables are available, run:

```bash
python main.py
```

The script loads the shared credentials, connects to PostgreSQL, prints the server version to confirm connectivity, and then blocks while consuming Kafka messages. Each transaction received from the backend is logged with the user id, amount, and purpose type so you can plug in downstream logic (e.g. training data collection or asynchronous classification).
