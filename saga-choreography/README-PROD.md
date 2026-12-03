# Movie Booking Saga (Choreography) — Production Operations & Architecture Guide (GCP)

> **Environment:** Google Cloud Platform (`asia-south1` — Mumbai) • **Tier-2 High Availability (Multi-Zone)**
> **Local Development Guide:** See [README.md](README.md)

---

## Interactive Architecture Walkthrough ("Head First" Visual Guide)

Follow the complete execution lifecycle below — from **External LoadBalancer ingress** through **GKE Autopilot**, **GCP Managed Kafka** (Happy Path & Payment-Failure Rollback Compensation), **Cloud SQL (3 Isolated Databases)**, **Technology Stack & Purpose**, and **Zero-Downtime Operations**:

![Head First Interactive Production Architecture Walkthrough](docs/images/prod-architecture-headfirst.gif)

---

## Table of Contents

1. [Architecture & Technology Stack Matrix](#1-architecture--technology-stack-matrix)
2. [GCP Production Resource Inventory](#2-gcp-production-resource-inventory)
3. [Production Repository Artifacts](#3-production-repository-artifacts)
4. [Day-1 Deployment Runbook (Build, Configure & Deploy)](#4-day-1-deployment-runbook-build-configure--deploy)
5. [Day-2 Operations: Graceful Stop, Start & Cost Control](#5-day-2-operations-graceful-stop-start--cost-control)
6. [Zero-Downtime Releases, Rollbacks & Scaling](#6-zero-downtime-releases-rollbacks--scaling)
7. [Production Verification, Smoke Tests & Cloud SQL Studio Audits](#7-production-verification-smoke-tests--cloud-sql-studio-audits)
8. [Observability Stack (OpenTelemetry + Prometheus + Grafana)](#8-observability-stack-opentelemetry--prometheus--grafana)
9. [Production Troubleshooting & Known Gotchas](#9-production-troubleshooting--known-gotchas)

---

## 1. Architecture & Technology Stack Matrix

This production deployment implements **Saga Choreography** with **Database-per-Service isolation**, **keyless IAM authentication**, and **multi-zone resilience** across `asia-south1-a`, `asia-south1-b`, and `asia-south1-c`.

| Layer | Technology & Version | GCP / K8s Component | Purpose & Architectural Rationale ("WHY?") |
| --- | --- | --- | --- |
| **Microservices Runtime** | Java 21 (Eclipse Temurin) + Spring Boot `3.5.7` | `booking-service`, `seat-inventory-service`, `payment-service` | LTS JVM with virtual-thread readiness, Spring Data JPA, Spring Kafka, and built-in `server.shutdown: graceful` (`30s` drain). |
| **Shared Event Contracts** | Maven module (`com.kumar:movie-booking-commons:1.0-SNAPSHOT`) | Compiled into all 3 service JARs | Single source of truth for Kafka event payloads (`BookingCreatedEvent`, `SeatReservedEvent`, `BookingPaymentEvent`) and topic/group names. |
| **Container Orchestration** | GKE Autopilot (Kubernetes `1.36.x`) | Regional cluster `saga-prod-gke`, namespace `saga-prod` | Fully managed regional control plane & auto-provisioned nodes across 3 zones; eliminates node OS patching and bills only for running pods. |
| **High Availability & Autoscaling** | K8s `Deployment`, `HPA v2`, `PDB`, `topologySpreadConstraints` | 2–6 replicas/service, `minAvailable: 1`, `maxUnavailable: 0` | Guarantees zero-downtime rolling updates, spreads pods across zones (`maxSkew: 1`), and scales automatically at 65% CPU utilization. |
| **Ingress & Network Isolation** | GCP External Passthrough LoadBalancer + K8s `ClusterIP` | Public LB on `booking-service` (`:80 → :9191`); `ClusterIP` on seat & payment | Minimizes attack surface: only `booking-service` is publicly reachable; `seat-inventory-service` and `payment-service` stay strictly internal. |
| **Event Streaming Backbone** | GCP Managed Service for Apache Kafka (`3.7.x`) | `saga-prod-kafka` (3 zones, 3 brokers, `RF=3`, 6 partitions/topic) | Decouples microservices via choreography; survives a full zone failure (`min.insync.replicas=2`) and matches 6 partitions to `HPA maxReplicas=6`. |
| **Kafka Auth & Durability** | `managed-kafka-auth-login-handler:1.0.6` (`SASL_SSL / OAUTHBEARER`) | `GcpLoginCallbackHandler` + `acks=all`, `enable.idempotence=true`, `ack-mode=record` | Keyless IAM token authentication (no static SASL passwords) with strict delivery guarantees and manual record-level offset commits. |
| **Relational Persistence** | Cloud SQL MySQL `8.4.13` + `mysql-socket-factory-connector-j-8:1.25.1` | Instance `saga-db-id` with **3 isolated DBs**: `booking`, `seat_inventory`, `payment` | Enforces Database-per-Service isolation (no cross-service table coupling); SocketFactory opens automatic IAM-authorized mTLS tunnels with zero cert rotation overhead. |
| **Payment Idempotency** | JPA `PaymentTransaction` (`UNIQUE(booking_id)`) | `payment.payment_transactions` | Guarantees duplicate Kafka redeliveries can never double-charge or corrupt saga state. |
| **Identity & Secrets** | GKE Workload Identity + Kubernetes `Secret` | `saga-prod/saga-app-ksa` ↔ `saga-app-gsa@...` + `saga-db-secret` | Zero service-account JSON key files in container images or volumes; DB credentials injected exclusively from K8s Secrets. |
| **CI/CD & Artifact Supply Chain** | Google Cloud Build + Artifact Registry | `cloudbuild.yaml` (`E2_HIGHCPU_8`) → `asia-south1-docker.pkg.dev/.../saga-services` | Builds all 3 services in parallel for `linux/amd64` with immutable version tags (`v1.0.0`, `v1.0.1`, ...). |
| **Health & Observability** | Spring Boot Actuator + Micrometer Prometheus + OpenTelemetry + Grafana | `/actuator/health/{liveness,readiness}`, `/actuator/prometheus`, Cloud Trace | Powers Kubernetes Startup/Readiness/Liveness probes, Prometheus metrics scraping, and end-to-end distributed tracing across Kafka hops. |

---

## 2. GCP Production Resource Inventory

All live production resources reside in a single GCP project and region for ultra-low inter-service latency:

| Resource | Verified Production Value |
| --- | --- |
| **GCP Project ID** | `project-248559b6-74c8-4ebd-820` (Project Number: `323952969314`) |
| **GCP Region & Zones** | `asia-south1` (`asia-south1-a`, `asia-south1-b`, `asia-south1-c`) |
| **VPC / Subnet** | `default` (`regions/asia-south1/subnetworks/default`) |
| **GKE Autopilot Cluster** | `saga-prod-gke` (Namespace: `saga-prod`) |
| **Public Ingress IP** | `34.93.75.47` (`booking-service` LoadBalancer, port `80 → 9191`) |
| **Artifact Registry** | `asia-south1-docker.pkg.dev/project-248559b6-74c8-4ebd-820/saga-services` |
| **Workload Identity (KSA ↔ GSA)** | `saga-prod/saga-app-ksa` ↔ `saga-app-gsa@project-248559b6-74c8-4ebd-820.iam.gserviceaccount.com` |
| **IAM Roles on `saga-app-gsa`** | `roles/cloudsql.client`, `roles/managedkafka.client`, `roles/cloudtrace.agent` |
| **Cloud SQL Instance** | `saga-db-id` (MySQL `8.4.13`, connection: `project-248559b6-74c8-4ebd-820:asia-south1:saga-db-id`) |
| **Cloud SQL Databases** | `booking` (`Booking`, `Booking_seatIds`), `seat_inventory` (`seat_inventory`), `payment` (`payment_transactions`) |
| **Cloud SQL App User** | `saga_app_user` (Host: `%`, Auth: Built-in, password stored in K8s Secret `saga-db-secret`) |
| **GCP Managed Kafka Cluster** | `saga-prod-kafka` (3 vCPU, 24 GiB RAM, 3 multi-zone brokers) |
| **Verified Kafka Bootstrap DNS** | `bootstrap-z8vwj3kw8f4cty4.a48d5d2d.asia-south1.managedkafka.s.cloud.goog:9092` |

### Production Kafka Topics & Consumer Groups

| Topic Name | Partitions | Replication | `min.insync.replicas` | Producer | Consumer(s) & Group ID |
| --- | ---: | ---: | ---: | --- | --- |
| `movie-booking-events` | `6` | `3` | `2` | `booking-service` | `seat-inventory-service` (`seat-event-group`) |
| `seat-reserved-topic` | `6` | `3` | `2` | `seat-inventory-service` | `payment-service` (`payment-event-group`), `booking-service` (`movie-booking-group`) |
| `payment-events` | `6` | `3` | `2` | `payment-service` | `seat-inventory-service` (`seat-event-group`) |

> **Note:** Local `NewTopic` auto-creation beans in `KafkaConfig.java` are annotated with `@Profile("!prod")` so production pods never attempt to create `RF=1` topics.

---

## 3. Production Repository Artifacts

| File | Purpose |
| --- | --- |
| [Dockerfile.service](Dockerfile.service) | Multi-stage Maven + Eclipse Temurin 21 JRE image builder parameterized by `SERVICE_NAME` |
| [.dockerignore](.dockerignore) | Excludes `.env*`, `target/`, IDE metadata, and docs from Docker build context |
| [cloudbuild.yaml](cloudbuild.yaml) | Parallel Cloud Build pipeline building and pushing all 3 `linux/amd64` images to Artifact Registry |
| [k8s/namespace.yaml](k8s/namespace.yaml) | Creates `saga-prod` namespace and Workload Identity-annotated `saga-app-ksa` ServiceAccount |
| [k8s/booking-service.yaml](k8s/booking-service.yaml) | Deployment (2 replicas), External `LoadBalancer`, HPA (2–6), PDB (`minAvailable: 1`) |
| [k8s/seat-inventory-service.yaml](k8s/seat-inventory-service.yaml) | Deployment (2 replicas, `SPRING_SQL_INIT_MODE=never`), `ClusterIP`, HPA (2–6), PDB (`minAvailable: 1`) |
| [k8s/payment-service.yaml](k8s/payment-service.yaml) | Deployment (2 replicas), `ClusterIP`, HPA (2–6), PDB (`minAvailable: 1`) |
| `*/src/main/resources/application-prod.yml` | Production profile: GCP Managed Kafka `SASL_SSL/OAUTHBEARER`, `acks=all`, graceful shutdown (`30s`), Actuator health/Prometheus endpoints |

---

## 4. Day-1 Deployment Runbook (Build, Configure & Deploy)

### 4.1 Prerequisites & CLI Context

```bash
export PROJECT_ID="project-248559b6-74c8-4ebd-820"
export REGION="asia-south1"
export CLUSTER_NAME="saga-prod-gke"
export NAMESPACE="saga-prod"

gcloud auth login
gcloud config set project "$PROJECT_ID"
gcloud container clusters get-credentials "$CLUSTER_NAME" --region "$REGION"
kubectl config current-context
```

### 4.2 Ensure Cloud Build Service Account Permissions (One-Time)

Newer GCP projects run Cloud Build under the Compute Engine default service account (`323952969314-compute@developer.gserviceaccount.com`). Ensure it has Artifact Registry, Storage, and Logging permissions:

```bash
export PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
export CB_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

for ROLE in roles/artifactregistry.writer roles/storage.objectAdmin roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:${CB_SA}" \
    --role="$ROLE"
done
```

### 4.3 Build & Push All 3 Container Images via Cloud Build

```bash
gcloud builds submit \
  --config=cloudbuild.yaml \
  --substitutions=_TAG=v1.0.0 \
  --region="$REGION" \
  .
```

Verify images exist in Artifact Registry:

```bash
gcloud artifacts docker images list \
  "asia-south1-docker.pkg.dev/${PROJECT_ID}/saga-services"
```

### 4.4 Provision Cloud SQL Databases & User (One-Time)

Connect to Cloud SQL (`saga-db-id`) via Cloud SQL Studio or `gcloud sql connect` and ensure the 3 isolated databases and application user exist:

```sql
CREATE DATABASE IF NOT EXISTS booking;
CREATE DATABASE IF NOT EXISTS seat_inventory;
CREATE DATABASE IF NOT EXISTS payment;

CREATE USER IF NOT EXISTS 'saga_app_user'@'%' IDENTIFIED BY '<STRONG_DB_PASSWORD>';
GRANT ALL PRIVILEGES ON booking.* TO 'saga_app_user'@'%';
GRANT ALL PRIVILEGES ON seat_inventory.* TO 'saga_app_user'@'%';
GRANT ALL PRIVILEGES ON payment.* TO 'saga_app_user'@'%';
FLUSH PRIVILEGES;
```

> **Initial Seat Seed Data:** Production sets `SPRING_SQL_INIT_MODE=never` on `seat-inventory-service` to prevent accidental resets on pod restarts. Seed `seat_inventory.seat_inventory` once via Cloud SQL Studio using [seat-inventory-service/src/main/resources/data.sql](seat-inventory-service/src/main/resources/data.sql).

### 4.5 Create Production Kafka Topics (One-Time)

```bash
for TOPIC in movie-booking-events seat-reserved-topic payment-events; do
  gcloud managed-kafka topics create "$TOPIC" \
    --cluster=saga-prod-kafka \
    --location="$REGION" \
    --partitions=6 \
    --replication-factor=3 \
    --configs="min.insync.replicas=2,retention.ms=604800000"
done

gcloud managed-kafka topics list --cluster=saga-prod-kafka --location="$REGION"
```

### 4.6 Configure Workload Identity & Kubernetes Secret

```bash
# 1. Apply namespace & ServiceAccount (saga-app-ksa)
kubectl apply -f k8s/namespace.yaml

# 2. Bind KSA -> GSA (one-time)
gcloud iam service-accounts add-iam-policy-binding \
  "saga-app-gsa@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[${NAMESPACE}/saga-app-ksa]"

# 3. Create DB password secret (NEVER commit real passwords to Git!)
kubectl create secret generic saga-db-secret \
  --namespace="$NAMESPACE" \
  --from-literal=SPRING_DATASOURCE_PASSWORD='<STRONG_DB_PASSWORD>' \
  --dry-run=client -o yaml | kubectl apply -f -
```

### 4.7 Deploy All Microservices to GKE Autopilot

```bash
kubectl apply -f k8s/booking-service.yaml
kubectl apply -f k8s/seat-inventory-service.yaml
kubectl apply -f k8s/payment-service.yaml

# Wait for all rollouts to succeed
kubectl rollout status deployment/seat-inventory-service -n "$NAMESPACE"
kubectl rollout status deployment/payment-service -n "$NAMESPACE"
kubectl rollout status deployment/booking-service -n "$NAMESPACE"

# Inspect pods, services, HPA, and PDB
kubectl get pods,svc,hpa,pdb -n "$NAMESPACE" -o wide
```

---

## 5. Day-2 Operations: Graceful Stop, Start & Cost Control

> **HEAD FIRST GOLDEN RULE:** Always **drain Ingress FIRST** and **stop the Database LAST**. When resuming, **start the Database FIRST** and **open Ingress LAST**. This guarantees zero dropped HTTP requests and zero half-processed Kafka saga events!

### 5.1 Graceful Production Shutdown (Pause to Save Compute Cost)

```bash
# Step 1: Stop public ingress first (halts new booking requests)
kubectl scale deployment/booking-service --replicas=0 -n saga-prod
sleep 15   # Let in-flight Kafka events finish downstream

# Step 2: Scale down downstream Kafka consumers gracefully
kubectl scale deployment/payment-service --replicas=0 -n saga-prod
kubectl scale deployment/seat-inventory-service --replicas=0 -n saga-prod

# Verify all pods terminated cleanly
kubectl get pods -n saga-prod

# Step 3: Stop Cloud SQL instance LAST (preserves all 3 DBs & data, stops vCPU/RAM billing)
gcloud sql instances patch saga-db-id --activation-policy=NEVER --quiet
```

> **Cost Note on GCP Managed Kafka (`saga-prod-kafka`):**
> - **GKE Autopilot (`saga-prod-gke`):** Scaling all deployments to `0` drops pod compute cost to **\$0** (only the regional cluster management fee applies).
> - **Cloud SQL (`saga-db-id`):** Setting `--activation-policy=NEVER` stops compute billing (only minimal disk storage applies).
> - **Managed Kafka (`saga-prod-kafka`):** GCP Managed Service for Apache Kafka currently has **no stop/pause API** — brokers continue billing while active. If pausing the environment for multiple days/weeks, delete and recreate the Kafka cluster (`gcloud managed-kafka clusters delete saga-prod-kafka --location=asia-south1`) and re-run Section 4.5 + update `SPRING_KAFKA_BOOTSTRAP_SERVERS` with the new cluster's `.s.cloud.goog` DNS record.

### 5.2 Graceful Production Resume (Start Up)

```bash
# Step 1: Start Cloud SQL FIRST and wait until RUNNABLE
gcloud sql instances patch saga-db-id --activation-policy=ALWAYS --quiet
gcloud sql instances describe saga-db-id --format="value(state)"

# Step 2: Start downstream consumers BEFORE opening public ingress
kubectl scale deployment/seat-inventory-service --replicas=2 -n saga-prod
kubectl scale deployment/payment-service --replicas=2 -n saga-prod
kubectl rollout status deployment/seat-inventory-service -n saga-prod
kubectl rollout status deployment/payment-service -n saga-prod

# Step 3: Start booking-service LAST
kubectl scale deployment/booking-service --replicas=2 -n saga-prod
kubectl rollout status deployment/booking-service -n saga-prod

# Step 4: Verify everything is Ready and Healthy
kubectl get pods,svc,hpa -n saga-prod
curl -s http://34.93.75.47/actuator/health | jq .
```

---

## 6. Zero-Downtime Releases, Rollbacks & Scaling

Each Deployment is configured with:
- `strategy.rollingUpdate.maxUnavailable: 0` & `maxSurge: 1` (new pod must pass Readiness before old pod begins terminating)
- `preStop: sleep 5` (gives GCP LoadBalancer time to deregister the terminating pod before Spring stops accepting traffic)
- `terminationGracePeriodSeconds: 45` paired with `server.shutdown: graceful` (`30s` drain)

### Deploy a New Version (e.g., `v1.0.1`)

```bash
# 1. Build and push immutable tag
gcloud builds submit --config=cloudbuild.yaml --substitutions=_TAG=v1.0.1 --region=asia-south1 .

# 2. Update image tags (or edit k8s/*.yaml and kubectl apply -f k8s/)
kubectl set image deployment/booking-service \
  booking-service=asia-south1-docker.pkg.dev/project-248559b6-74c8-4ebd-820/saga-services/booking-service:v1.0.1 \
  -n saga-prod
kubectl set image deployment/seat-inventory-service \
  seat-inventory-service=asia-south1-docker.pkg.dev/project-248559b6-74c8-4ebd-820/saga-services/seat-inventory-service:v1.0.1 \
  -n saga-prod
kubectl set image deployment/payment-service \
  payment-service=asia-south1-docker.pkg.dev/project-248559b6-74c8-4ebd-820/saga-services/payment-service:v1.0.1 \
  -n saga-prod

# 3. Monitor zero-downtime rollout
kubectl rollout status deployment/booking-service -n saga-prod
kubectl rollout status deployment/seat-inventory-service -n saga-prod
kubectl rollout status deployment/payment-service -n saga-prod
```

### Instant Rollback

```bash
kubectl rollout history deployment/booking-service -n saga-prod
kubectl rollout undo deployment/booking-service -n saga-prod
```

### Inspect Autoscaling & Resource Pressure

```bash
kubectl get hpa,pdb -n saga-prod
kubectl top pods -n saga-prod
```

---

## 7. Production Verification, Smoke Tests & Cloud SQL Studio Audits

### 7.1 Live Endpoints

| Service | Access Method | Key Endpoints |
| --- | --- | --- |
| `booking-service` | Public LB (`http://34.93.75.47`) | `POST /booking-service/bookSeat`, `GET /booking-service/bookings`, `GET /swagger-ui/index.html`, `GET /actuator/health`, `GET /actuator/prometheus` |
| `seat-inventory-service` | Internal `ClusterIP` (`kubectl port-forward svc/seat-inventory-service 9292:9292 -n saga-prod`) | `GET /seat-inventory/seats`, `GET /actuator/health`, `GET /actuator/prometheus` |
| `payment-service` | Internal `ClusterIP` (`kubectl port-forward svc/payment-service 9393:9393 -n saga-prod`) | `GET /payment-service/payments`, `GET /payment-service/payments/{bookingId}`, `GET /actuator/health`, `GET /actuator/prometheus` |

### 7.2 End-to-End Smoke Tests (`curl`)

**1. Happy Path (`amount <= 2000` → Booking `CONFIRMED`, Seat `LOCKED`, Payment `SUCCESS`):**

```bash
curl -s -X POST "http://34.93.75.47/booking-service/bookSeat" \
  -H "Content-Type: application/json" \
  -d '{
    "showId": "SHOW-101",
    "seatIds": ["A1"],
    "userId": "user-prod-smoke",
    "amount": 1500
  }' | jq .
```

**2. Compensation Rollback Path (`amount > 2000` → Payment `FAILED` → Seat Released to `AVAILABLE` → Booking `FAILED`):**

```bash
curl -s -X POST "http://34.93.75.47/booking-service/bookSeat" \
  -H "Content-Type: application/json" \
  -d '{
    "showId": "SHOW-101",
    "seatIds": ["A2"],
    "userId": "user-prod-rollback",
    "amount": 3500
  }' | jq .
```

Wait 2–3 seconds for asynchronous Kafka choreography, then verify the booking rolled back to `FAILED`:

```bash
curl -s "http://34.93.75.47/booking-service/bookings" | jq .
```

### 7.3 Cloud SQL Studio Audit Queries

> **Reminder:** Always qualify table names with their database prefix (`booking.`, `seat_inventory.`, `payment.`) because Cloud SQL Studio defaults to the `mysql` system schema.

```sql
-- 1. Inspect Bookings
SELECT * FROM booking.Booking ORDER BY createdAt DESC LIMIT 20;

-- 2. Inspect Seat Inventory states (AVAILABLE vs LOCKED)
SELECT id, showId, seatNumber, status, currentBookingId, lastUpdated
FROM seat_inventory.seat_inventory
ORDER BY showId, seatNumber;

-- 3. Inspect Payment Transactions & Idempotency Records
SELECT booking_id, user_id, amount, status, failure_reason, created_at
FROM payment.payment_transactions
ORDER BY created_at DESC LIMIT 20;

-- 4. Cross-Database Saga Reconciliation Audit
SELECT
  b.bookingCode,
  b.status          AS booking_status,
  b.amount,
  p.status          AS payment_status,
  p.failure_reason,
  s.seatNumber,
  s.status          AS seat_status
FROM booking.Booking b
LEFT JOIN payment.payment_transactions p ON p.booking_id = b.bookingCode
LEFT JOIN seat_inventory.seat_inventory s ON s.currentBookingId = b.bookingCode
ORDER BY b.createdAt DESC
LIMIT 20;
```

---

## 8. Observability Stack (OpenTelemetry + Prometheus + Grafana)

All three Spring Boot services already bundle `spring-boot-starter-actuator` and `micrometer-registry-prometheus` and expose `/actuator/prometheus`. Install the monitoring stack **directly inside `saga-prod-gke`** (in a dedicated `observability` namespace) so scraping stays inside the VPC.

### 8.1 Install Prometheus & Grafana (`kube-prometheus-stack`)

> **GKE Autopilot Requirement:** Disable `nodeExporter` (`nodeExporter.enabled=false`) because Autopilot blocks privileged host-network DaemonSets.

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts
helm repo update

helm upgrade --install kube-prom prometheus-community/kube-prometheus-stack \
  --namespace observability --create-namespace \
  --set nodeExporter.enabled=false \
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.retention=15d \
  --set grafana.service.type=ClusterIP \
  --set grafana.adminPassword='<STRONG_GRAFANA_PASSWORD>'
```

### 8.2 Add a `ServiceMonitor` for All 3 Saga Services

Apply a `ServiceMonitor` so Prometheus scrapes `/actuator/prometheus` every `15s`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: saga-services-monitor
  namespace: observability
spec:
  namespaceSelector:
    matchNames: ["saga-prod"]
  selector:
    matchExpressions:
      - key: app
        operator: In
        values: ["booking-service", "seat-inventory-service", "payment-service"]
  endpoints:
    - port: http
      path: /actuator/prometheus
      interval: 15s
```

### 8.3 Zero-Code Distributed Tracing (OpenTelemetry Operator → GCP Cloud Trace)

1. Install cert-manager and `opentelemetry-operator` in `observability`.
2. Deploy an `OpenTelemetryCollector` configured with the `googlecloud` exporter (`saga-app-gsa` already has `roles/cloudtrace.agent`; Cloud Trace includes 2.5M free spans/month).
3. Add the annotation `instrumentation.opentelemetry.io/inject-java: "observability/saga-java-instrumentation"` to the Pod template of each `k8s/*.yaml` Deployment to automatically trace HTTP → Cloud SQL → Kafka Producer → Kafka Consumer across all 3 microservices without changing Java source code.

### 8.4 Securely Access Grafana (No Public Exposure)

```bash
kubectl port-forward svc/kube-prom-grafana 3000:80 -n observability
# Open http://localhost:3000 (User: admin, Password: <STRONG_GRAFANA_PASSWORD>)
# Recommended Grafana Community Dashboards: ID 19004 (Spring Boot 3.x), ID 4701 (JVM Micrometer), ID 7589 (Kafka)
```

---

## 9. Production Troubleshooting & Known Gotchas

These are real production issues encountered and resolved during deployment — keep this table handy during incidents:

| Symptom / Error | Root Cause | Verified Fix |
| --- | --- | --- |
| Kafka `NXDOMAIN` or `SSL handshake failed` inside GKE | `bootstrap.saga-prod-kafka...cloud.goog` didn't resolve inside GKE, and a custom CNAME triggers a TLS SAN mismatch against `*.a48d5d2d.asia-south1.managedkafka.s.cloud.goog`. | Always use the exact A-record hostname from the Managed Kafka Private Cloud DNS zone: `bootstrap-z8vwj3kw8f4cty4.a48d5d2d.asia-south1.managedkafka.s.cloud.goog:9092`. |
| `Access denied for user 'saga_app_user'@'cloudsqlproxy~...'` | Cloud SQL SocketFactory connections arrive from `cloudsqlproxy~<ip>`, rejecting users restricted to `localhost`. | Create `saga_app_user` with Host `%` and `Built-in` authentication. |
| Cloud SQL Studio `Error 1146: Table 'mysql.Booking' doesn't exist` | Cloud SQL Studio opens in the `mysql` default schema. | Always DB-qualify queries: `booking.Booking`, `seat_inventory.seat_inventory`, `payment.payment_transactions`. |
| Spring Boot fails to parse `.env.prod` JDBC URL or password | Java `.properties` loader treats surrounding double quotes (`"..."`) and inline `# comments` as literal characters. | Never wrap values in quotes or add inline `#` comments in `.env*` files. |
| Cloud Build `403` error uploading source to GCS bucket | Modern GCP projects execute Cloud Build as `<project-number>-compute@developer.gserviceaccount.com`. | Grant `roles/storage.objectAdmin`, `roles/artifactregistry.writer`, and `roles/logging.logWriter` to the Compute Engine default SA (see Section 4.2). |
| `kube-prometheus-stack` pod stuck `Pending` on GKE Autopilot | Autopilot denies privileged host-network DaemonSets (`nodeExporter`). | Pass `--set nodeExporter.enabled=false` to Helm. |

### Quick Incident Triage Commands

```bash
# Check pod health, restarts, and recent K8s events
kubectl get pods -n saga-prod -o wide
kubectl get events -n saga-prod --sort-by='.lastTimestamp' | tail -n 25

# Tail live structured logs for a service
kubectl logs -l app=booking-service -n saga-prod --tail=100 -f
kubectl logs -l app=seat-inventory-service -n saga-prod --tail=100 -f
kubectl logs -l app=payment-service -n saga-prod --tail=100 -f

# Inspect Kafka consumer groups on GCP Managed Kafka
gcloud managed-kafka consumer-groups list \
  --cluster=saga-prod-kafka \
  --location=asia-south1
```
