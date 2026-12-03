# Movie Booking Saga (Choreography)

A movie seat booking microservice demo implementing the **Saga Choreography** pattern using three Spring Boot services communicating asynchronously over Apache Kafka, backed by MySQL, with shared DTOs and event contracts in `movie-booking-commons`.

> **Deploying or Managing GCP Production?**
> See **[README-PROD.md](README-PROD.md)** for the interactive "Head First" production architecture walkthrough GIF, full GCP (`asia-south1`) runbooks, Cloud SQL Studio queries, Observability setup, and graceful start/stop procedures.

## Architecture & Booking Flow

The animation below illustrates how a booking request flows across services. If payment fails (simulated when `amount > 2000`), `seat-inventory-service` compensates by releasing the locked seats and notifying `booking-service` to mark the booking as `FAILED`.

![Animated movie booking saga: Booking Service sends a booking event to Seat Inventory, which reserves seats and sends a reservation event to Payment; payment results return to Seat Inventory.](docs/images/booking-saga-flow.gif)

### Modules & Services

| Module | Port | Main Class | Responsibilities & Stack |
| --- | ---: | --- | --- |
| `movie-booking-commons` | — | — | Shared Java 21 DTOs, event records, and Kafka topic/group constants (`org.javatechie:movie-booking-commons:1.0-SNAPSHOT`) |
| `booking-service` | `9191` | `com.kumar.ReservationServiceApplication` | Spring Boot 3.5.7, Java 21, Spring Web, Spring Data JPA, MySQL, Spring Kafka, springdoc OpenAPI. Persists bookings and initiates/finalizes the saga |
| `seat-inventory-service` | `9292` | `com.kumar.SeatInventoryServiceApplication` | Spring Boot 3.5.7, Java 21, Spring Web, Spring Data JPA, MySQL, Spring Kafka. Locks seats, auto-seeds `data.sql`, and releases seats on payment failure |
| `payment-service` | `9393` | `com.kumar.PaymentServiceApplication` | Spring Boot 3.5.7, Java 21, Spring Web, Spring Kafka. Simulated payment processor (no database required): `amount <= 2000` succeeds, `amount > 2000` fails |

### Infrastructure & Kafka Topics

- **MySQL**: `localhost:3306`, schema `saga_choreography` (shared by `booking-service` and `seat-inventory-service`).
- **Apache Kafka**: `localhost:9092`.

| Kafka Topic | Producer | Consumer(s) & Group ID | Auto-Created By |
| --- | --- | --- | --- |
| `movie-booking-events` | `booking-service` | `seat-inventory-service` (`seat-event-group`) | `booking-service` `KafkaConfig` (3 partitions) |
| `seat-reserved-topic` | `seat-inventory-service` | `payment-service` (`payment-event-group`), `booking-service` (`movie-booking-group`) | `seat-inventory-service` `KafkaConfig` (3 partitions) |
| `payment-events` | `payment-service` | `seat-inventory-service` (`seat-event-group`) | Kafka broker auto-topic creation on first publish |

---

## How to Start the Project (Step by Step)

Run all shell commands from the repository root directory containing `movie-booking-commons`, `booking-service`, `seat-inventory-service`, and `payment-service`.

### Step 1: Verify Prerequisites

Ensure the following tools are installed:

- **JDK 21** (`java -version`)
- **Apache Maven 3.9+** (`mvn -version`)
- **MySQL 8+** (expected on `localhost:3306`)
- **Apache Kafka** (expected on `localhost:9092`)

On macOS with Homebrew, install MySQL and Kafka if needed:

```bash
brew install mysql kafka
```

### Step 2: Start Infrastructure (MySQL & Kafka)

Start MySQL and Kafka before starting any Spring Boot service.

**macOS (Homebrew):**

```bash
brew services start mysql
brew services start kafka
```

**Verify both are running and listening on their expected ports:**

```bash
brew services list
lsof -i :3306 -i :9092
```

> **Non-Homebrew / Linux / Manual installs:** Start MySQL (e.g., `sudo systemctl start mysql`) and Kafka (e.g., `kafka-server-start.sh config/kraft/server.properties`) using the commands for your environment, ensuring MySQL listens on `localhost:3306` and Kafka on `localhost:9092` with topic auto-creation enabled (enabled by default in Kafka).

### Step 3: Prepare the MySQL Database & `.env` Configuration

#### 3a. Create the database and application user (recommended)

Connect via CLI

You can now connect in the CLI:
mysql -h 127.0.0.1 -u root -p
## Enter your actual MySQL root password when prompted, then update SPRING_DATASOURCE_PASSWORD in both .env and .env.dev to match
Connect to MySQL as an administrator (`mysql -u root -p`) and run:

```sql
CREATE DATABASE IF NOT EXISTS saga_choreography;
CREATE USER IF NOT EXISTS 'saga_app'@'localhost' IDENTIFIED BY 'saga_password';
GRANT ALL PRIVILEGES ON saga_choreography.* TO 'saga_app'@'localhost';
FLUSH PRIVILEGES;
```

> If you connect as a user with `CREATE` privileges (such as `root`), including `?createDatabaseIfNotExist=true` in `SPRING_DATASOURCE_URL` will create `saga_choreography` automatically on startup.

#### 3b. Create a `.env` (or `.env.dev`) file in the project root

All three services are configured with `spring.config.import` to automatically load `.env` and `.env.<active-profile>` (defaulting to `dev`) from the project root. Because `.env*` files are gitignored, create `.env` in the project root with your local credentials:

```properties
# Active Spring profile (dev | test | prod)
SPRING_PROFILES_ACTIVE=dev

# MySQL configuration (used by booking-service & seat-inventory-service)
SPRING_DATASOURCE_URL=jdbc:mysql://localhost:3306/saga_choreography?createDatabaseIfNotExist=true
SPRING_DATASOURCE_USERNAME=saga_app
SPRING_DATASOURCE_PASSWORD=saga_password

# JPA / Hibernate settings (optional; these are the defaults)
SPRING_JPA_SHOW_SQL=true
SPRING_JPA_HIBERNATE_DDL_AUTO=update

# Kafka broker
SPRING_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

> **Multiple environments:** You can create profile-specific files such as `.env.dev`, `.env.test`, and `.env.prod`, and switch profiles via `SPRING_PROFILES_ACTIVE=<profile>`. Environment variables passed directly on the command line override values from `.env`.

### Step 4: Build the Shared Module and All Services

Each module has its own `pom.xml`. You **must** install `movie-booking-commons` to your local Maven repository first so the three services can resolve it:

```bash
mvn -f movie-booking-commons/pom.xml clean install
mvn -f seat-inventory-service/pom.xml clean package -DskipTests
mvn -f payment-service/pom.xml clean package -DskipTests
mvn -f booking-service/pom.xml clean package -DskipTests
```

### Step 5: Start Each Service in Recommended Order

Open **three separate terminal windows** in the project root and start the services in the order below so downstream consumers and seeded seat inventory are ready before `booking-service` accepts requests.

#### Terminal 1 — Start `seat-inventory-service` (port `9292`)

```bash
java -jar seat-inventory-service/target/seat-inventory-service-0.0.1-SNAPSHOT.jar
```

Wait until you see `Started SeatInventoryServiceApplication`. On startup, this service automatically:
- Creates/updates the `seat_inventory` table via Hibernate (`ddl-auto: update`).
- Seeds sample seats for `SHOW_101`, `SHOW_202`, and `SHOW_303` from [`seat-inventory-service/src/main/resources/data.sql`](seat-inventory-service/src/main/resources/data.sql) (idempotent via `WHERE NOT EXISTS`, safe across restarts).
- Creates the `seat-reserved-topic` Kafka topic and subscribes to `movie-booking-events` and `payment-events`.

#### Terminal 2 — Start `payment-service` (port `9393`)

```bash
java -jar payment-service/target/payment-service-0.0.1-SNAPSHOT.jar
```

Wait until you see `Started PaymentServiceApplication`. This service does not require MySQL; it connects to Kafka and subscribes to `seat-reserved-topic`.

#### Terminal 3 — Start `booking-service` (port `9191`)

```bash
java -jar booking-service/target/booking-service-0.0.1-SNAPSHOT.jar
```

Wait until you see `Started ReservationServiceApplication`. It creates/updates the `Booking` tables via Hibernate, creates `movie-booking-events`, subscribes to `seat-reserved-topic`, and exposes Swagger UI at `http://localhost:9191/swagger-ui/index.html`.

> **Alternative — Run without `.env` file or via Maven:**
> You can pass environment variables inline instead of using `.env`, or run directly with Spring Boot Maven plugin:
> ```bash
> SPRING_DATASOURCE_URL="jdbc:mysql://localhost:3306/saga_choreography?createDatabaseIfNotExist=true" \
> SPRING_DATASOURCE_USERNAME=saga_app \
> SPRING_DATASOURCE_PASSWORD=saga_password \
>   mvn -f seat-inventory-service/pom.xml spring-boot:run
> ```

### Step 6: Verify All Services Are Healthy

Run these checks in a fourth terminal:

```bash
# 1. Check Payment Service health
curl -s http://localhost:9393/payment-service/health

# 2. Check Seat Inventory Service & verify sample seats were auto-seeded
curl -s http://localhost:9292/seat-inventory-service/seats/show/SHOW_101

# 3. Check Booking Service
curl -s http://localhost:9191/booking-service/bookings
```

You can also open Booking Service Swagger UI in a browser:
- `http://localhost:9191/swagger-ui/index.html`

### Step 7: Test the End-to-End Saga Flow

The auto-seeded seats for `SHOW_101` include available seats `A1`, `A2`, and `A5` (`A3` is `LOCKED` and `A4` is `RESERVED`).

#### Scenario A: Successful Booking (`amount <= 2000`)

```bash
curl -X POST http://localhost:9191/booking-service/bookSeat \
  -H 'Content-Type: application/json' \
  -d '{
    "reservationId": "demo-1",
    "showId": "SHOW_101",
    "seatIds": ["A1"],
    "userId": "user-1",
    "timestamp": "2026-10-08T12:00:00Z",
    "amount": 1500
  }'
```

Expected flow in logs:
1. `booking-service` saves the booking with a generated `bookingCode` (returned as `reservationId`), initial status `CONFIRMED`, and publishes `BookingCreatedEvent`.
2. `seat-inventory-service` locks seat `A1` (`LOCKED`) and publishes `SeatReservedEvent(reserved=true)`.
3. `payment-service` approves payment (`1500 <= 2000`) and publishes `BookingPaymentEvent(paymentCompleted=true)`.
4. `seat-inventory-service` keeps seat `A1` locked.

#### Scenario B: Payment Failure & Seat Compensation (`amount > 2000`)

```bash
curl -X POST http://localhost:9191/booking-service/bookSeat \
  -H 'Content-Type: application/json' \
  -d '{
    "reservationId": "demo-2",
    "showId": "SHOW_101",
    "seatIds": ["A2"],
    "userId": "user-2",
    "timestamp": "2026-10-08T12:05:00Z",
    "amount": 2500
  }'
```

Expected flow in logs:
1. `booking-service` saves the booking (initial status `CONFIRMED` before the async saga finishes) and publishes `BookingCreatedEvent`.
2. `seat-inventory-service` locks seat `A2` and publishes `SeatReservedEvent(reserved=true)`.
3. `payment-service` rejects payment (`2500 > 2000`) and publishes `BookingPaymentEvent(paymentCompleted=false)`.
4. `seat-inventory-service` releases seat `A2` back to `AVAILABLE` and publishes `SeatReservedEvent(reserved=false)`.
5. `booking-service` marks the booking status as `FAILED`.

Verify the compensated state by querying the returned `reservationId` (booking code) and seat status:

```bash
curl -s http://localhost:9191/booking-service/bookings/<bookingCode>
curl -s http://localhost:9292/seat-inventory-service/seats/show/SHOW_101
```

---

## REST Endpoints Reference

| Service | Method | Endpoint | Description |
| --- | --- | --- | --- |
| `booking-service` (`:9191`) | `POST` | `/booking-service/bookSeat` | Create a booking and trigger the choreography saga |
| `booking-service` (`:9191`) | `GET` | `/booking-service/bookings` | List all bookings |
| `booking-service` (`:9191`) | `GET` | `/booking-service/bookings/{bookingCode}` | Fetch a single booking by booking code |
| `seat-inventory-service` (`:9292`) | `GET` | `/seat-inventory-service/seats` | List all seats across all shows |
| `seat-inventory-service` (`:9292`) | `GET` | `/seat-inventory-service/seats/show/{showId}` | List seats for a show (e.g., `SHOW_101`, `SHOW_202`, `SHOW_303`) |
| `seat-inventory-service` (`:9292`) | `GET` | `/seat-inventory-service/seats/booking/{bookingId}` | List seats currently locked for a booking code |
| `seat-inventory-service` (`:9292`) | `POST` | `/seat-inventory-service/seats/reserve` | Directly trigger seat reservation (`BookingCreatedEvent` body) |
| `seat-inventory-service` (`:9292`) | `POST` | `/seat-inventory-service/seats/release/{bookingId}` | Directly release seats for a booking code |
| `payment-service` (`:9393`) | `GET` | `/payment-service/health` | Service status and simulated payment limit (`2000`) |
| `payment-service` (`:9393`) | `POST` | `/payment-service/process` | Directly trigger payment processing (`SeatReservedEvent` body) |

---

## Run from IntelliJ IDEA

1. Import each module's `pom.xml` (`movie-booking-commons`, `booking-service`, `seat-inventory-service`, `payment-service`) as Maven projects and reload Maven.
2. Run `mvn -f movie-booking-commons/pom.xml clean install` once (or run the Maven `install` lifecycle on `movie-booking-commons`).
3. Ensure MySQL and Kafka are running (Step 2) and `.env` is present in the project root (Step 3).
4. Create three **Application** run configurations using **JDK 21**:
   - **Seat Inventory**: Main class `com.kumar.SeatInventoryServiceApplication`, working directory `<repo-root>/seat-inventory-service`
   - **Payment**: Main class `com.kumar.PaymentServiceApplication`, working directory `<repo-root>/payment-service`
   - **Booking**: Main class `com.kumar.ReservationServiceApplication`, working directory `<repo-root>/booking-service`
5. Because `application.yml` imports `../.env`, the root `.env` file is picked up automatically. Alternatively, add `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD` under **Environment variables** for Booking and Seat Inventory.
6. Start them in order: **Seat Inventory** -> **Payment** -> **Booking**.

---

## How to Stop the Project Gracefully

Stopping components in the **reverse order of startup** ensures no new bookings enter the pipeline while in-flight Kafka messages finish processing, consumer offsets are committed cleanly, and MySQL connection pools close without aborted transactions.

### Step 1: Let In-Flight Sagas Complete

Stop sending new HTTP requests to `booking-service` and wait a few seconds for any in-progress Kafka events in the service logs to finish processing.

### Step 2: Stop the Spring Boot Services Gracefully (Reverse Order)

Stop the services in this order:
1. **`booking-service` (`9191`)** — stops accepting new booking requests first.
2. **`payment-service` (`9393`)** — drains any in-flight payment events and leaves `payment-event-group`.
3. **`seat-inventory-service` (`9292`)** — finishes any final seat lock/release database writes, commits Kafka offsets, and closes its HikariCP connection pool cleanly.

Choose the method matching how you launched them:

- **If running in foreground terminals:**
  Press **`Ctrl+C`** (`SIGINT`) **once** in each terminal in the order above, and wait for the JVM to exit cleanly (you will see Tomcat shut down, Kafka listener containers stop, and HikariPool close). Avoid pressing `Ctrl+C` repeatedly.

- **If running in IntelliJ IDEA:**
  Click the **Stop** button (red square) **once** on each service tab in order (`Booking` -> `Payment` -> `Seat Inventory`). Avoid clicking the force-kill skull icon unless a process is hung.

- **If running in the background (by PID / port):**
  Send `SIGTERM` (`kill -15`) — **not** `kill -9` — so Spring Boot executes its shutdown hooks, stops Kafka consumers cleanly, and closes database connections:

  ```bash
  # 1. Stop booking-service (port 9191)
  kill -15 $(lsof -ti :9191) 2>/dev/null || true

  # Wait briefly for in-flight Kafka events to drain
  sleep 3

  # 2. Stop payment-service (port 9393)
  kill -15 $(lsof -ti :9393) 2>/dev/null || true

  # 3. Stop seat-inventory-service (port 9292)
  kill -15 $(lsof -ti :9292) 2>/dev/null || true
  ```

### Step 3: Stop Apache Kafka

Stop Kafka **only after** all three Spring Boot services have exited, so all consumer groups disconnect cleanly without rebalance errors:

**macOS (Homebrew):**

```bash
brew services stop kafka
```

**Manual Kafka installation:**

```bash
kafka-server-stop.sh
# If running Kafka in legacy ZooKeeper mode, stop ZooKeeper after Kafka:
# zookeeper-server-stop.sh
```

### Step 4: Stop MySQL

Stop MySQL **after** `booking-service` and `seat-inventory-service` have stopped so all pending writes flush cleanly to disk:

**macOS (Homebrew):**

```bash
brew services stop mysql
```

**Linux (systemd):**

```bash
sudo systemctl stop mysql
```

### Step 5: Verify Clean Shutdown

Confirm that no application or infrastructure processes remain bound to the project ports:

```bash
lsof -i :9191 -i :9292 -i :9393 -i :9092 -i :3306
```

If using Homebrew on macOS, also check service status:

```bash
brew services list
```

All project ports should return empty output and both `kafka` and `mysql` should show as `stopped`.

### Optional: Reset Local Database State for a Fresh Run

If you want to wipe test bookings and restore all sample seats to their initial seeded state before your next run (while MySQL is running and Spring Boot services are stopped):

```bash
mysql -h 127.0.0.1 -u saga_app -p -e "DROP DATABASE IF EXISTS saga_choreography; CREATE DATABASE saga_choreography;"
```

The next time `seat-inventory-service` and `booking-service` start, Hibernate will recreate the tables and `seat-inventory-service` will automatically re-seed `data.sql`.
