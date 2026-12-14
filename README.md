# Spring Patient Management System

A microservices-based patient management system built with Spring Boot, gRPC, Protocol Buffers, and Apache Kafka.

## Features

- **Patient CRUD REST API (`patient-service`):** Create, retrieve, update, and delete patient records (`UUID` ID, name, unique email, address, date of birth, and registration date) with Jakarta Bean Validation and centralized exception handling (`@ControllerAdvice`).
- **Synchronous Billing Provisioning via gRPC (`billing-service`):** When a patient is created, `patient-service` invokes `BillingService.createBillingAccount` over gRPC (`billing_service.proto`) to provision a billing account (`accountId` and `ACTIVE` status).
- **Asynchronous Event Streaming via Kafka (`notification-service`):** On patient creation, `patient-service` serializes a `PatientEvent` (`PATIENT_CREATED`) with Protocol Buffers and publishes it to the `patient` Kafka topic, where `notification-service` consumes and parses events under consumer group `patient-events`.
- **OpenAPI Docs & Actuator:** `patient-service` includes `springdoc-openapi-starter-webmvc-ui` for API documentation (`/v3/api-docs` / Swagger UI) and `spring-boot-starter-actuator`.
- **Zero-Setup H2 Database (PostgreSQL Ready):** Configured out of the box with an H2 in-memory database, H2 console, and startup seed data (`data.sql` with 15 sample patients), while including the PostgreSQL JDBC driver for external database overrides.

## Architecture Overview

```text
REST Client ──(HTTP :4000)──▶ patient-service ──(gRPC :9001)──▶ billing-service
                                     │
                           (Kafka :9092, topic: patient)
                                     ▼
                           notification-service
```

## Tech Stack

- **Language & Build:** Java 25, Maven (Maven Wrapper `mvnw` / `mvnw.cmd` included per service)
- **Frameworks:** Spring Boot (`4.1.0` in `patient-service`; `4.1.1` in `billing-service` and `notification-service`), Spring Web MVC, Spring Data JPA, Jakarta Bean Validation, Spring Boot Actuator
- **RPC & Serialization:** Spring gRPC (`spring-boot-starter-grpc-client` / `spring-boot-starter-grpc-server`), Protocol Buffers (`protobuf-maven-plugin`)
- **Messaging:** Spring for Apache Kafka (`spring-boot-starter-kafka`)
- **Databases:** H2 in-memory database (default), PostgreSQL driver (`org.postgresql:postgresql`)
- **API Docs & Utilities:** Springdoc OpenAPI UI (`2.8.5`), Lombok, SLF4J (`2.0.18`)
- **Containers:** Multi-stage Dockerfiles (`maven:3.9.16-eclipse-temurin-25` + `eclipse-temurin:25-jdk`) for `patient-service` and `billing-service`

## Project Structure

```text
Spring-PatientManagement/
├── billing-service/
│   ├── src/main/
│   │   ├── java/com/pm/billingservice/
│   │   │   ├── grpc/BillingGrpcService.java          # gRPC server (createBillingAccount)
│   │   │   └── BillingServiceApplication.java
│   │   ├── proto/billing_service.proto               # BillingService gRPC contract
│   │   └── resources/application.properties          # HTTP (4001) & gRPC (9001) config
│   ├── Dockerfile                                    # Container build (ports 4001, 9001)
│   ├── mvnw / mvnw.cmd                               # Maven Wrapper
│   └── pom.xml
├── notification-service/
│   ├── src/main/
│   │   ├── java/com/pm/notificationservice/
│   │   │   ├── kafka/KafkaConsumer.java              # Kafka listener (topic: patient)
│   │   │   └── NotificationServiceApplication.java
│   │   ├── proto/patient_event.proto                 # PatientEvent Protobuf schema
│   │   └── resources/application.properties          # Kafka consumer config
│   ├── mvnw / mvnw.cmd
│   └── pom.xml
├── patient-service/
│   ├── src/main/
│   │   ├── java/com/pm/patientservice/
│   │   │   ├── controller/PatientController.java     # /patients REST endpoints
│   │   │   ├── dto/                                  # Request/Response DTOs & validation groups
│   │   │   ├── exception/                            # Custom exceptions & GlobalExceptionHandler
│   │   │   ├── grpc/BillingServiceGrpcClient.java    # gRPC client for billing-service
│   │   │   ├── kafka/KafkaProducer.java              # Protobuf PatientEvent Kafka producer
│   │   │   ├── mapper/PatientMapper.java             # Entity ↔ DTO conversion
│   │   │   ├── model/Patient.java                    # JPA Patient entity
│   │   │   ├── repository/PatientRepository.java     # Spring Data JPA repository
│   │   │   ├── service/PatientService.java           # Business logic, gRPC & Kafka calls
│   │   │   └── PatientServiceApplication.java
│   │   ├── proto/
│   │   │   ├── billing_service.proto
│   │   │   └── patient_event.proto
│   │   └── resources/
│   │       ├── application.properties                # H2, gRPC target, Kafka & port (4000) config
│   │       └── data.sql                              # Patient table DDL & 15 seed records
│   ├── Dockerfile                                    # Container build (port 4000)
│   ├── mvnw / mvnw.cmd
│   └── pom.xml
├── requests/
│   ├── api-requests/patient-service/
│   │   └── get-patients.http                         # Sample REST request
│   └── grpc-requests/billing-service/
│       └── create-billing-account.http               # Sample gRPC request
└── README.md
```

## Getting Started

### Prerequisites

- **Java 25** (JDK 25)
- **Apache Kafka** broker reachable on `localhost:9092` (required for `POST /patients` event publishing and `notification-service` consumption)
- **Maven** *(optional — each service includes `./mvnw` / `mvnw.cmd`)*
- **Docker** *(optional, for running Kafka or building the `patient-service` and `billing-service` images)*

### 1. Clone the Repository

```bash
git clone https://github.com/BadrishVasu/PatientManagementSystem-Spring.git
cd PatientManagementSystem-Spring
```

### 2. Ensure Kafka Is Running

`patient-service` and `notification-service` are configured on `main` to connect to a Kafka broker on port `9092`. Make sure a Kafka broker is running on `localhost:9092` before creating patients.

### 3. Database Configuration (`patient-service`)

By default on `main`, `patient-service/src/main/resources/application.properties` uses an **H2 in-memory database** (`jdbc:h2:mem:testdb`, username `admin`, password `password`) with `spring.sql.init.mode=always`, which runs `data.sql` on startup and seeds 15 sample patients.

To run against **PostgreSQL** instead, override the Spring datasource properties via environment variables (or `application.properties`):

```bash
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/db
SPRING_DATASOURCE_USERNAME=admin_user
SPRING_DATASOURCE_PASSWORD=password
```

### 4. Run the Services

Start `billing-service` first so the gRPC server on port `9001` is available when creating patients.

**Linux / macOS:**

```bash
# Terminal 1 — billing-service (HTTP :4001, gRPC :9001)
cd billing-service
./mvnw spring-boot:run

# Terminal 2 — notification-service (HTTP :8080, Kafka consumer)
cd notification-service
./mvnw spring-boot:run

# Terminal 3 — patient-service (HTTP :4000)
cd patient-service
./mvnw spring-boot:run
```

**Windows PowerShell:**

```powershell
# Terminal 1 — billing-service (HTTP :4001, gRPC :9001)
cd billing-service
.\mvnw.cmd spring-boot:run

# Terminal 2 — notification-service (HTTP :8080, Kafka consumer)
cd notification-service
.\mvnw.cmd spring-boot:run

# Terminal 3 — patient-service (HTTP :4000)
cd patient-service
.\mvnw.cmd spring-boot:run
```

### Service Ports & Protocols

| Service | HTTP Port | gRPC Port | Role |
| :--- | :--- | :--- | :--- |
| `patient-service` | `4000` | — | Patient REST API, JPA/H2 persistence, gRPC client, Kafka producer |
| `billing-service` | `4001` | `9001` | gRPC server (`BillingService`) |
| `notification-service` | `8080` *(default)* | — | Kafka consumer (`patient` topic, group `patient-events`) |

### Useful Maven Commands

Run inside any service directory (`patient-service`, `billing-service`, or `notification-service`):

| Command (Linux/macOS) | Command (Windows) | Description |
| :--- | :--- | :--- |
| `./mvnw spring-boot:run` | `.\mvnw.cmd spring-boot:run` | Compile Protobufs and start the service |
| `./mvnw test` | `.\mvnw.cmd test` | Run unit/context tests |
| `./mvnw clean package` | `.\mvnw.cmd clean package` | Build executable Spring Boot JAR |

### Docker Builds (Optional)

Dockerfiles are included for `patient-service` and `billing-service`:

```bash
docker build -t pms-billing-service ./billing-service
docker build -t pms-patient-service ./patient-service
```

## API, gRPC & Kafka Events

### REST Endpoints (`patient-service` — `/patients`)

OpenAPI JSON is served at **`http://localhost:4000/v3/api-docs`** (and Swagger UI at **`http://localhost:4000/swagger-ui/index.html`**).

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/patients` | Fetch all patients |
| `GET` | `/patients/{id}` | Fetch a single patient by `UUID` |
| `POST` | `/patients` | Create a patient, call `BillingService.createBillingAccount`, and emit `PATIENT_CREATED` |
| `PUT` | `/patients/{id}` | Update `name`, `email`, `address`, and `dateOfBirth` for an existing patient |
| `DELETE` | `/patients/{id}` | Delete a patient by `UUID` (`204 No Content`) |

**Example `POST /patients` request body:**

```json
{
  "name": "John Doe",
  "email": "john.doe@example.com",
  "address": "123 Main St, Springfield",
  "dateOfBirth": "1985-06-15",
  "registeredDate": "2024-01-10"
}
```

> **Note:** `registeredDate` is required on `POST /patients` (`CreatePatientValidationGroup`), while `PUT /patients/{id}` validates only `name`, `email`, `address`, and `dateOfBirth`.

**Example `PatientResponseDTO` payload:**

```json
{
  "id": "123e4567-e89b-12d3-a456-426614174000",
  "name": "John Doe",
  "email": "john.doe@example.com",
  "address": "123 Main St, Springfield",
  "dateOfBirth": "1985-06-15"
}
```

### gRPC Service (`billing-service` — `BillingService`)

Defined in `billing_service.proto` and exposed on port `9001`:

- **`rpc createBillingAccount (BillingRequest) returns (BillingResponse)`**
  - **Request:** `patientId`, `name`, `email`
  - **Response:** `accountId`, `status` (returns `"ACTIVE"`)

Sample request files for IntelliJ/VS Code HTTP Client are available under `requests/`:
- `requests/api-requests/patient-service/get-patients.http`
- `requests/grpc-requests/billing-service/create-billing-account.http`

### Kafka Events (`patient` Topic)

Defined in `patient_event.proto` (`patient.events.PatientEvent`) with fields `patientId`, `name`, `email`, and `eventType`:

- **Producer (`patient-service`):** Serializes `PatientEvent` (`eventType = "PATIENT_CREATED"`) as `byte[]` and publishes it to the `patient` topic upon patient creation.
- **Consumer (`notification-service`):** Listens on topic `patient` (`groupId = "patient-events"`) and deserializes incoming `byte[]` payloads into `PatientEvent`.
