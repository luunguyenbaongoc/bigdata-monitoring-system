# Mini Project - FastAPI

A basic FastAPI project with CRUD operations.

## Installation

```bash
pip install -r requirements.txt
```

## Run the server

```bash
uvicorn producer:app --reload
```

Or:

```bash
python producer.py
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/` | Welcome message |
| GET | `/health` | Health check |
| GET | `/items` | Get all items |
| GET | `/items/{id}` | Get item by ID |
| POST | `/items` | Create new item |
| PUT | `/items/{id}` | Update item |
| DELETE | `/items/{id}` | Delete item |

## API Documentation

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc

## Kibana UI
- http://localhost:5601

## Run Big Data Pipeline (Kafka -> Spark -> Elasticsearch)

```bash
docker compose up -d
```

Nếu vừa sửa `docker-compose.yml`, chạy lại:

```bash
docker compose up -d --force-recreate
```

Chạy FastAPI producer:

```bash
uvicorn producer:app --reload
```

Chép file code spark_processor.py vào container spark:

```bash
docker cp spark_processor.py spark-master:/opt/bitnami/spark/
```

Submit Spark Streaming job spark_processor.py (không dùng `-u root`):

```bash
docker exec -it spark-master spark-submit --conf "spark.jars.ivy=/tmp/.ivy2" --conf "spark.driver.extraJavaOptions=-Duser.name=spark" --conf "spark.executor.extraJavaOptions=-Duser.name=spark" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.10.2 /opt/bitnami/spark/spark_processor.py
```

Chép file code spark_alerting.py vào container spark:

```bash
docker cp spark_alerting.py spark-master:/opt/bitnami/spark/
```

Submit Spark Streaming job spark_alerting.py (không dùng `-u root`):

```bash
docker exec -it spark-master spark-submit --conf "spark.jars.ivy=/tmp/.ivy2" --conf "spark.driver.extraJavaOptions=-Duser.name=spark" --conf "spark.executor.extraJavaOptions=-Duser.name=spark" --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.10.2 /opt/bitnami/spark/spark_alerting.py
```