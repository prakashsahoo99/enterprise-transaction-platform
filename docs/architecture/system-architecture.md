
# Enterprise Transaction Processing Platform

## 1. Overview

The Enterprise Transaction Processing Platform is a Java 17 and Spring Boot application designed to accept and manage financial-style transactions.

The current implementation provides REST APIs, request validation, PostgreSQL persistence, Liquibase database migrations and idempotency protection.

## 2. Technology Stack

| Component | Technology |
|---|---|
| Language | Java 17 |
| Framework | Spring Boot 3.5.7 |
| Build | Maven |
| API | Spring Web REST |
| Validation | Jakarta Bean Validation |
| Persistence | Spring Data JPA |
| Database | PostgreSQL 16 |
| Schema management | Liquibase |
| Testing | JUnit 5, Mockito |
| CI | GitHub Actions |
| Containerisation | Docker Compose |

## 3. Current System Architecture

```mermaid
flowchart TD
    A[API Consumer] -->|HTTP REST Request| B[Spring Boot Application]

    subgraph Application
        B --> C[Transaction Controller]
        C --> D[Request Validation]
        D --> E[Transaction Service]
        E --> F[Idempotency Handling]
        F --> G[Transaction Repository]
    end

    G -->|JPA / SQL| H[(PostgreSQL)]

    I[Liquibase] -->|Database Migrations| H

    J[GitHub Actions] -->|Maven Build and Tests| K[CI Pipeline]
```

## 4. Transaction Creation Flow

```mermaid
sequenceDiagram
    participant Client
    participant API as Transaction Controller
    participant Service as Transaction Service
    participant DB as PostgreSQL

    Client->>API: POST /api/v1/transactions
    Note over Client,API: Idempotency-Key header
    API->>API: Validate request
    API->>Service: Create transaction
    Service->>DB: Insert if key is new

    alt New idempotency key
        DB-->>Service: Insert successful
        Service->>DB: Read created transaction
        DB-->>Service: Transaction record
        Service-->>API: Transaction response
    else Existing key, same payload
        DB-->>Service: No insert
        Service->>DB: Read existing transaction
        DB-->>Service: Existing transaction
        Service-->>API: Original transaction
    else Existing key, different payload
        Service-->>API: Idempotency conflict
        API-->>Client: HTTP 409
    end

    API-->>Client: HTTP 201 / 409
```

## 5. Idempotency Design

Every transaction creation request requires an Idempotency-Key.

The database enforces uniqueness through a unique constraint.

The application uses PostgreSQL ON CONFLICT DO NOTHING to handle concurrent duplicate submissions.

| Scenario | Expected behaviour |
|---|---|
| New key | Create transaction |
| Same key and same payload | Return existing transaction |
| Same key and different payload | Return HTTP 409 |
| Concurrent duplicate requests | Only one transaction is inserted |

## 6. Database Design

### payment_transaction

| Column | Type | Description |
|---|---|---|
| id | UUID | Primary key |
| idempotency_key | VARCHAR(100) | Unique request key |
| reference | VARCHAR(100) | Business reference |
| amount | NUMERIC(19,2) | Transaction amount |
| currency | VARCHAR(3) | Currency code |
| status | VARCHAR(20) | Transaction status |
| created_at | TIMESTAMP WITH TIME ZONE | Creation timestamp |

## 7. Planned Architecture Extensions

The following capabilities are planned for future development:

- Transactional Outbox pattern
- Apache Kafka event publishing
- Asynchronous transaction processing
- Retry and dead-letter handling
- OAuth2 / JWT security
- Distributed tracing and observability
- Kubernetes deployment

These are roadmap items and are not part of the current implementation.
