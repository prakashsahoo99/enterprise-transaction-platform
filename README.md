![Java 17 Maven CI](https://github.com/prakashsahoo99/enterprise-transaction-platform/actions/workflows/maven-build.yml/badge.svg)
# Enterprise Transaction Processing Platform

A Java 17 / Spring Boot portfolio project demonstrating reliable transaction intake, PostgreSQL persistence and idempotent API design.

## Technology

- Java 17
- Spring Boot 3.5.x
- Maven
- Spring Web, Validation, Spring Data JPA
- PostgreSQL 16
- Liquibase
- JUnit 5 and Mockito

## Current capabilities

- Create a transaction using `POST /api/v1/transactions`
- Retrieve a transaction using `GET /api/v1/transactions/{transactionId}`
- Validate request payloads
- Require an `Idempotency-Key` header
- Return the original transaction for an identical retry
- Return HTTP 409 if the same idempotency key is reused with a different payload
- Create and evolve the schema through Liquibase

## Run locally

Requirements: JDK 17, Maven 3.9+, Docker Desktop or Docker Engine.

1. Start PostgreSQL:

   ```bash
   docker compose up -d
   ```

2. Run tests:

   ```bash
   mvn clean test
   ```

3. Start the application:

   ```bash
   mvn spring-boot:run
   ```

Application URL: `http://localhost:8080`

Health endpoint: `http://localhost:8080/actuator/health`

## API examples

Create a transaction:

```bash
curl -i -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-10001-attempt-1" \
  -d '{
    "reference": "ORDER-10001",
    "amount": 1250.50,
    "currency": "INR"
  }'
```

Example response:

```json
{
  "transactionId": "generated-uuid",
  "reference": "ORDER-10001",
  "amount": 1250.50,
  "currency": "INR",
  "status": "ACCEPTED",
  "createdAt": "2026-01-01T10:00:00Z"
}
```

Retry the exact same request with the same `Idempotency-Key`: the API returns the existing transaction rather than creating a duplicate. Reuse that key with a different payload: the API returns HTTP 409.

Retrieve a transaction:

```bash
curl http://localhost:8080/api/v1/transactions/{transactionId}
```

## IntelliJ IDEA setup

1. Extract the project archive.
2. Open the extracted `enterprise-transaction-platform` directory in IntelliJ IDEA.
3. Set Project SDK to JDK 17.
4. Set the Maven importer JDK to 17.
5. Allow IntelliJ to import dependencies from `pom.xml`.
6. Start PostgreSQL using `docker compose up -d`.
7. Run `TransactionPlatformApplication`.

## GitHub publication

Create an empty GitHub repository named `enterprise-transaction-platform`, then from the project directory:

```bash
git init
git add .
git commit -m "Initial transaction platform with idempotent API"
git branch -M main
git remote add origin https://github.com/prakashsahoo99/enterprise-transaction-platform.git
git push -u origin main
```

## Roadmap

1. Transactional outbox and Kafka publishing
2. Asynchronous transaction processor
3. Retry policy and dead-letter topic
4. OAuth2/JWT security
5. Resilience4j and observability
6. Docker image and Kubernetes deployment
7. Integration and performance tests

## Architecture

- [System Architecture](docs/architecture/system-architecture.md)