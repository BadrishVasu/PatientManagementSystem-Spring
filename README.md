# Spring Patient Management System

A microservices-based patient management system built with Spring Boot, Spring Cloud Gateway, gRPC, Protocol Buffers, PostgreSQL, and Apache Kafka.

## Features

- **API Gateway (`api-gateway`):** Reactive Spring Cloud Gateway routing external HTTP traffic (`/api/patients/**` and `/api-docs/patients`) to `patient-service`.
- **Patient CRUD REST API (`patient-service`):** Create, retrieve, update, and delete patient records (`UUID` ID, name, unique email, address, date of birth, and registration date) with Jakarta Bean Validation and centralized exception handling (`@ControllerAdvice`).
- **Synchronous Billing Provisioning via gRPC (`billing-service`):** When a patient is created, `patient-service` invokes `BillingService.createBillingAccount` over gRPC (`billing_service.proto`) to provision a billing account (`accountId` and `ACTIVE` status).
- **Asynchronous Event Streaming via Kafka (`notification-service`):** On patient creation, `patient-service` serializes a `PatientEvent` (`PATIENT_CREATED`) with Protocol Buffers and publishes it to the `patient` Kafka topic, where `notification-service` consumes and parses events under consumer group `patient-events`.
- **OpenAPI Docs & Actuator:** `patient-service` includes `springdoc-openapi-starter-webmvc-ui` for API documentation (`/v3/api-docs` / Swagger UI) and `spring-boot-starter-actuator`.
- **Dockerized PostgreSQL + KRaft Kafka Stack:** Orchestrated via `pms-compose.yaml` with `.env` configuration, with commented H2/`localhost` properties preserved for running services directly on the host.

## Architecture Overview

```text
REST Client ──▶ api-gateway (:4003) ──(HTTP :4000)──▶ patient-service ──(gRPC :9001)──▶ billing-service (:4001 / :9001)
                                                             │  ▲
                                                             │  └──(JDBC :5432)──▶ PostgreSQL (pms-patient-service-db)
                                                             │
                                               (Kafka :29092, topic: patient)
                                                             ▼
                                                   notification-service (:4002)
```

## Tech Stack

- **Language & Build:** Java 25, Maven (Maven Wrapper `mvnw` / `mvnw.cmd` included per service)
- **Frameworks:** Spring Boot (`4.1.0` in `patient-service`; `4.1.1` in `billing-service` and `notification-service`; `4.1.2` in `api-gateway`), Spring Cloud Gateway Server WebFlux (`2025.1.4`), Spring Web MVC, Spring Data JPA, Jakarta Bean Validation, Spring Boot Actuator
- **RPC & Serialization:** Spring gRPC (`spring-boot-starter-grpc-client` / `spring-boot-starter-grpc-server`), Protocol Buffers (`protobuf-maven-plugin`)
- **Messaging:** Spring for Apache Kafka (`spring-boot-starter-kafka`), Apache Kafka `4.3.2` (KRaft mode)
- **Databases:** PostgreSQL (`postgres:latest` via Docker Compose), H2 in-memory database (optional host development)
- **API Docs & Utilities:** Springdoc OpenAPI UI (`2.8.5`), Lombok, SLF4J (`2.0.18`)
- **Containers:** Multi-stage Dockerfiles (`maven:3.9.16-eclipse-temurin-25` + `eclipse-temurin:25-jdk`) for all four services, orchestrated by `pms-compose.yaml`

## Project Structure

```text
Spring-PatientManagement/
├── api-gateway/
│   ├── src/main/
│   │   ├── java/com/pm/apigateway/
│   │   │   └── ApiGatewayApplication.java
│   │   └── resources/application.yml                 # Gateway routes (/api/patients/**, /api-docs/patients) & port (4003)
│   ├── Dockerfile                                    # Multi-stage container build
│   ├── mvnw / mvnw.cmd                               # Maven Wrapper
│   └── pom.xml
├── billing-service/
│   ├── src/main/
│   │   ├── java/com/pm/billingservice/
│   │   │   ├── grpc/BillingGrpcService.java          # gRPC server (createBillingAccount)
│   │   │   └── BillingServiceApplication.java
│   │   ├── proto/billing_service.proto               # BillingService gRPC contract
│   │   └── resources/application.properties          # HTTP (4001) & gRPC (9001) config
│   ├── Dockerfile                                    # Multi-stage container build (ports 4001, 9001)
│   ├── mvnw / mvnw.cmd                               # Maven Wrapper
│   └── pom.xml
├── notification-service/
│   ├── src/main/
│   │   ├── java/com/pm/notificationservice/
│   │   │   ├── kafka/KafkaConsumer.java              # Kafka listener (topic: patient)
│   │   │   └── NotificationServiceApplication.java
│   │   ├── proto/patient_event.proto                 # PatientEvent Protobuf schema
│   │   └── resources/application.properties          # Kafka consumer & HTTP (4002) config
│   ├── Dockerfile                                    # Multi-stage container build (port 4002)
│   ├── mvnw / mvnw.cmd                               # Maven Wrapper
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
│   │       ├── application.properties                # Docker/PostgreSQL defaults (commented H2/localhost for host dev)
│   │       └── data.sql                              # Patient table DDL & 15 seed records
│   ├── Dockerfile                                    # Multi-stage container build (port 4000)
│   ├── mvnw / mvnw.cmd                               # Maven Wrapper
│   └── pom.xml
├── requests/
│   ├── api-requests/patient-service/
│   │   └── get-patients.http                         # Sample REST request
│   └── grpc-requests/billing-service/
│       └── create-billing-account.http               # Sample gRPC request
├── .env.example                                      # Environment variable template for Docker Compose
├── .gitignore
├── pms-compose.yaml                                  # Full stack Compose file (DB, Kafka, 4 services)
└── README.md
```

## Getting Started

### Option A: Run the Full Stack with Docker Compose (Recommended)

#### Prerequisites
- **Docker** and **Docker Compose**

#### 1. Clone the Repository

```bash
git clone https://github.com/BadrishVasu/PatientManagementSystem-Spring.git
cd PatientManagementSystem-Spring
```

#### 2. Create `.env` from `.env.example`

Copy `.env.example` to `.env` (`.env` is gitignored via `.gitignore`):

```powershell
Copy-Item .env.example .env
```

Update the values in `.env` for your local machine:
- `PATIENT_DB_NAME`, `PATIENT_DB_USER`, `PATIENT_DB_PASSWORD`: PostgreSQL credentials shared by `pms-patient-service-db` and `pms-patient-service`.
- `PATIENT_DB_DATA_PATH`: Local host directory for PostgreSQL data persistence.
- `HOST_IP`: Use a numeric IP such as `127.0.0.1` (required by Docker `ports:` bindings).
- `PATIENT_DB_HOST_PORT`, `KAFKA_HOST_PORT`, `API_GATEWAY_PORT`: Host-mapped ports.
- `SPRING_JPA_HIBERNATE_DDL_AUTO` / `SPRING_SQL_INIT_MODE`: Set `update` / `always` for local seeding, or `validate` / `never` when schema and data are already initialized.

#### 3. Start All Services

```bash
docker compose -f pms-compose.yaml up --build
```

Once running, send API requests through the gateway on `http://localhost:<API_GATEWAY_PORT>/api/patients` (OpenAPI JSON at `http://localhost:<API_GATEWAY_PORT>/api-docs/patients`).

---

### Option B: Run Services Directly on the Host

#### Prerequisites
- **Java 25** (JDK 25)
- **Apache Kafka** broker reachable on `localhost:9092` (required for `POST /patients` event publishing and `notification-service` consumption)
- **Maven** *(optional — each service includes `./mvnw` / `mvnw.cmd`)*

#### 1. Enable Host Development Properties

The default `application.properties` and `application.yml` files target Docker container hostnames (`pms-kafka`, `pms-billing-service`, `pms-patient-service`). Before running outside Docker:
- **`patient-service/src/main/resources/application.properties`:** Uncomment the H2 database and `static://localhost:9092` Kafka block, and switch `spring.grpc.client.channel.billing_service.target` to `static://localhost:9001` (or pass `SPRING_DATASOURCE_*` env vars to point at PostgreSQL).
- **`notification-service/src/main/resources/application.properties`:** Uncomment `spring.kafka.bootstrap-servers=static://localhost:9092`.
- **`api-gateway/src/main/resources/application.yml`:** Point both route `uri` entries to `http://localhost:4000` if running the gateway on the host.

#### 2. Run the Services

Start `billing-service` first so the gRPC server on port `9001` is available when creating patients.

**Linux / macOS:**

```bash
# Terminal 1 — billing-service (HTTP :4001, gRPC :9001)
cd billing-service
./mvnw spring-boot:run

# Terminal 2 — notification-service (HTTP :4002, Kafka consumer)
cd notification-service
./mvnw spring-boot:run

# Terminal 3 — patient-service (HTTP :4000)
cd patient-service
./mvnw spring-boot:run

# Terminal 4 — api-gateway (HTTP :4003)
cd api-gateway
./mvnw spring-boot:run
```

**Windows PowerShell:**

```powershell
# Terminal 1 — billing-service (HTTP :4001, gRPC :9001)
cd billing-service
.\mvnw.cmd spring-boot:run

# Terminal 2 — notification-service (HTTP :4002, Kafka consumer)
cd notification-service
.\mvnw.cmd spring-boot:run

# Terminal 3 — patient-service (HTTP :4000)
cd patient-service
.\mvnw.cmd spring-boot:run

# Terminal 4 — api-gateway (HTTP :4003)
cd api-gateway
.\mvnw.cmd spring-boot:run
```

### Service Ports & Protocols

| Service | Container Port(s) | Host Port (Compose) | Role |
| :--- | :--- | :--- | :--- |
| `api-gateway` | `4003` (HTTP) | `${API_GATEWAY_PORT}` | API Gateway (`/api/patients/**`, `/api-docs/patients`) |
| `patient-service` | `4000` (HTTP) | Internal only | Patient REST API, JPA/PostgreSQL (or H2), gRPC client, Kafka producer |
| `billing-service` | `4001` (HTTP), `9001` (gRPC) | Internal only | gRPC server (`BillingService`) |
| `notification-service` | `4002` (HTTP) | Internal only | Kafka consumer (`patient` topic, group `patient-events`) |
| `pms-patient-service-db` | `5432` | `${PATIENT_DB_HOST_PORT}` | PostgreSQL database for `patient-service` |
| `pms-kafka` | `29092` (internal), `9092` (external), `9093` (controller) | `${KAFKA_HOST_PORT}` | Single-node Apache Kafka KRaft broker |

### Useful Maven Commands

Run inside any service directory (`api-gateway`, `patient-service`, `billing-service`, or `notification-service`):

| Command (Linux/macOS) | Command (Windows) | Description |
| :--- | :--- | :--- |
| `./mvnw spring-boot:run` | `.\mvnw.cmd spring-boot:run` | Compile Protobufs (where configured) and start the service |
| `./mvnw test` | `.\mvnw.cmd test` | Run unit/context tests |
| `./mvnw clean package` | `.\mvnw.cmd clean package` | Build executable Spring Boot JAR |

### Docker Builds (Individual Images)

```bash
docker build -t pms-api-gateway ./api-gateway
docker build -t pms-billing-service ./billing-service
docker build -t pms-notification-service ./notification-service
docker build -t pms-patient-service ./patient-service
```

## API, gRPC & Kafka Events

### Gateway Routes (`api-gateway`)

- **`/api/patients/**`** → strips `/api` and forwards to `patient-service` (`/patients/**`)
- **`/api-docs/patients`** → rewrites to `/v3/api-docs` on `patient-service`

### REST Endpoints (`patient-service` — `/patients`)

OpenAPI JSON is served at **`http://localhost:4000/v3/api-docs`** (or **`http://localhost:<API_GATEWAY_PORT>/api-docs/patients`** via the gateway).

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