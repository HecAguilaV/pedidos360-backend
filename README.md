# Pedidos360 — Backend (Microservicios Cloud Native — v3.2.2)

> **Hub de Arquitectura e IaC:** [HecAguilaV/Pedidos360](https://github.com/HecAguilaV/Pedidos360) · **Repositorio Frontend:** [HecAguilaV/pedidos360-frontend](https://github.com/HecAguilaV/pedidos360-frontend)

Backend distribuido para la plataforma de comercio electrónico y logística **Pedidos360**, desarrollado **individualmente** por **Héctor Águila** ([`@HecAguilaV`](https://github.com/HecAguilaV)) como proyecto semestral (*Desarrollo Cloud Native I* — Duoc UC).

La arquitectura fue **construida y probada en vivo sobre AWS Academy** (entorno académico/sandbox de sesiones temporales, no servicio de producción permanente), integrando EC2, 3 AWS API Gateways separados (Frontend HTTP, Backend HTTP con 84 rutas explícitas sin `{proxy+}` y WebSocket Serverless `wss://`), AWS Lambda, AWS Cognito y Amazon DynamoDB con Streams, junto con **Microsoft Entra ID** y **Transbank Webpay Plus** (integración). Las plantillas IaC (Terraform y CloudFormation) y la colección Postman viven en el [hub principal](https://github.com/HecAguilaV/Pedidos360).

---

## 1. Stack Tecnológico

- **Lenguaje y Framework:** Java 21, Spring Boot `3.4.3`, Spring Security (`oauth2-resource-server`), Spring Data JPA, Spring AMQP, Spring Kafka, Maven multi-módulo (builds Docker glibc `maven:3.9-eclipse-temurin-21`).
- **Edge & Seguridad Cloud:**
  - **AWS API Gateway Backend HTTP (`pedidos360-backend-api`, 84 rutas explícitas por método sin `{proxy+}` + CORS nativo)** apuntando directo a `:8081-:8088` en EC2.
  - **AWS Lambda Dual Authorizer (`lambda-dual-authorizer`, Java 21)** validando tokens RS256 de **Microsoft Entra ID** (Staff) y **AWS Cognito** (Clientes).
  - **AWS API Gateway WebSocket (`pedidos360-websocket-api`, `wss://.../prod`)** + Lambdas `pedidos360-ws-mensajero` y `pedidos360-ws-streams` disparadas por **DynamoDB Streams**.
- **Bases de Datos (Persistencia Políglota):**
  - **PostgreSQL 16:** persistencia transaccional (OLTP) de órdenes, catálogo, carrito, pagos, envíos y cupones.
  - **Amazon DynamoDB:** persistencia NoSQL real en AWS (`Pedidos360_Interacciones` + Stream, `Pedidos360_Recomendaciones`, `Pedidos360_AlertasFraude` + Stream y `ConexionesWebSocket`) mediante IAM Role (`LabInstanceProfile`).
- **Mensajería y Streaming en Alta Disponibilidad (HA):**
  - **RabbitMQ 3 (Clúster de 2 nodos):** coreografía de órdenes y pagos (`TopicExchange` + `DirectExchange`), DLX/DLQ y administración vía API.
  - **Apache Kafka (`cp-kafka:7.5.0`, Clúster de 3 brokers + 3 Zookeepers, `pedidos360-ha-cluster`):** factor de replicación `3`, `3` particiones por tópico, **retención de 10 días (`864000000` ms)**, `Kafka-UI` (`:8090`) y manejo de errores con tópicos `.DLT`.
- **Integraciones Externas y Contenedores:** Transbank Webpay Plus (integración), Gmail SMTP (boletas electrónicas en HTML) y Docker Compose (`docker-compose.yml` + overlay `docker-compose.ha.yml`).

---

## 2. Diagrama de Arquitectura del Sistema

```mermaid
flowchart TD
    Cliente["Navegador / Angular 22 SPA"]

    subgraph AWS_Edge["Borde AWS (3 API Gateways), Seguridad e Identidad"]
        APIGW_F["API Gateway Frontend HTTP (SPA -> Nginx :80)"]
        APIGW_B["API Gateway Backend HTTP (84 rutas explícitas)"]
        APIGW_W["API Gateway WebSocket (wss://.../prod)"]
        Lambda["Lambda Dual Authorizer (Java 21)"]
        LambdaWS["Lambdas WebSocket (mensajero + streams)"]
        Entra["Microsoft Entra ID (Staff: Admin / Despachador)"]
        Cognito["AWS Cognito (Clientes)"]
    end

    subgraph MS["Microservicios Spring Boot 3.4.3 (Java 21 en EC2)"]
        MS_Ped["pedidos-service (:8081)"]
        MS_Prod["productos-service (:8082)"]
        MS_Cart["carrito-service (:8083)"]
        MS_Notif["notifications-service (:8084)"]
        MS_Env["envios-service (:8085)"]
        MS_Pag["pagos-service (:8086) - Webpay & Antifraude 60s"]
        MS_Ana["analytics-recommendations-service (:8087) - Top-3 & Kafka Admin"]
        MS_Cup["cupones-service (:8088) - Cupones v1"]
    end

    subgraph Brokers["Mensajería y Streaming HA"]
        Rabbit["RabbitMQ Clúster HA (2 nodos: :5672 / :15672-:15673)"]
        Kafka["Apache Kafka HA (3 brokers RF=3, retention 10d + Kafka-UI :8090)"]
    end

    subgraph Datos_Externos["Persistencia y Servicios Externos"]
        PG[("PostgreSQL 16 (:5432)")]
        DDB[("Amazon DynamoDB (4 tablas + Streams NEW_IMAGE)")]
        Webpay["Transbank Webpay Plus (Integración)"]
        SMTP["Gmail SMTP (Boletas HTML)"]
    end

    Cliente -->|HTTPS SPA| APIGW_F
    Cliente -->|HTTPS REST + JWT| APIGW_B
    Cliente <-->|WSS Tiempo Real| APIGW_W
    APIGW_B -->|Valida Bearer JWT| Lambda
    Lambda -.->|JWKS RS256| Entra & Cognito
    APIGW_B -->|Directo :8081-:8088| MS_Ped & MS_Prod & MS_Cart & MS_Notif & MS_Env & MS_Pag & MS_Ana & MS_Cup
    APIGW_W <--> LambdaWS <--> DDB

    MS_Ped & MS_Prod & MS_Cart & MS_Env & MS_Pag & MS_Cup --> PG
    MS_Ana --> DDB

    MS_Pag -->|Inicio y Commit| Webpay
    MS_Notif -->|Envío boleta| SMTP

    MS_Ped -->|orden.creada| Rabbit
    Rabbit -->|stock, carrito, envíos, correo, pagos| MS_Prod & MS_Cart & MS_Env & MS_Notif & MS_Pag
    MS_Pag -->|pago.procesado| Rabbit
    Rabbit -->|Confirma pago| MS_Ped & MS_Notif

    MS_Prod & MS_Cart & MS_Ped & MS_Cup -->|interacciones-user| Kafka
    MS_Pag -->|payment-attempts, fraud-alerts| Kafka
    Kafka -->|Consumo tiempo real y .DLT| MS_Ana & MS_Cup
```

---

## 3. Flujo de Compra, Pasarela Webpay Plus y Eventos

Al confirmar una compra con **Transbank Webpay Plus**, las órdenes nacen en `PENDIENTE_WEBPAY` (aisladas del pago automático B2B). Tras confirmar el pago en Transbank y validar la regla antifraude en Kafka, la coreografía asíncrona actualiza orden, stock, carrito, envío y emite la boleta por correo:

```mermaid
sequenceDiagram
    autonumber
    actor Cliente as Cliente (SPA)
    participant Ped as pedidos-service
    participant Pag as pagos-service
    participant TBK as Transbank Webpay Plus
    participant Kafka as Kafka HA (3 brokers)
    participant Ana as analytics-service
    participant Rabbit as RabbitMQ HA (2 nodos)
    participant Otros as productos / envios / carrito / notifications

    Cliente->>Ped: POST /api/v1/pedidos (orden PENDIENTE_WEBPAY)
    Ped->>Rabbit: Publica "orden.creada" (orders.exchange)
    Rabbit->>Otros: Descuenta stock, limpia carrito, crea guía TRACK-...
    Rabbit->>Otros: notifications-service envía aviso "Pendiente de Pago"

    Cliente->>Pag: POST /api/v1/pagos/webpay/iniciar
    Pag->>Kafka: Emite intento en "payment-attempts"
    Note over Pag,Kafka: Si usuario/tarjeta > 3 intentos en 60s -> HTTP 429 + "fraud-alerts"
    Pag->>TBK: Crea transacción Webpay Plus
    TBK-->>Cliente: Formulario Webpay y retorno con token_ws

    Cliente->>Pag: POST /api/v1/pagos/webpay/commit
    Pag->>TBK: Confirma transacción (commit)
    Pag->>Rabbit: Publica "pago.procesado" (payments.direct.exchange)
    Rabbit->>Ped: Actualiza estado a PAGADO (o PAGO_RECHAZADO)
    Rabbit->>Otros: notifications-service envía Boleta Electrónica SMTP
    Kafka->>Ana: Procesa eventos clickstream/fraude -> DynamoDB Streams -> Lambda -> AWS WSS
```

---

## 4. Módulos y Microservicios

El repositorio está estructurado como un proyecto Maven multi-módulo (`com.pedidos360:pedidos360-backend`):

| Módulo | Puerto | Responsabilidad Principal |
|---|---|---|
| **`pedidos-service`** | `8081` | Gestión de órdenes (`PENDIENTE`, `PENDIENTE_WEBPAY`, `PAGADO`, `PAGO_RECHAZADO`), aislamiento por propietario JWT para clientes y publicación en `orders.exchange` / `interacciones-user`. |
| **`productos-service`** | `8082` | Catálogo, CRUD administrativo (`POST`/`PUT`/`DELETE` y ajuste rápido de stock `PUT /{id}/stock`), descuento por eventos RabbitMQ y emisión de vistas a Kafka. |
| **`carrito-service`** | `8083` | Carrito persistente por usuario, vaciado asíncrono al confirmar orden y emisión de eventos `cart` a Kafka. |
| **`notifications-service`** | `8084` | Envío de correos HTML vía Gmail SMTP (aviso `PENDIENTE_WEBPAY`, boleta oficial al recibir `pago.procesado` aprobado o rechazo). |
| **`envios-service`** | `8085` | Generación de guías (`TRACK-2026-XXXXX`), seguimiento público por código y gestión operativa de despachos (`PEDIDO_CONFIRMADO`, `PREPARANDO_PAQUETE`, `EN_TRANSITO`, `ENTREGADO`). |
| **`pagos-service`** | `8086` | Integración con **Transbank Webpay Plus**, regla antifraude en tiempo real sobre Kafka (`>3` intentos en `60s` → `429` + `fraud-alerts`), CRUD administrativo RabbitMQ (`RabbitOpsController`) y pausa/reanudación de listeners. |
| **`analytics-recommendations-service`** | `8087` | Consumo Kafka de clickstream/fraude, persistencia en **Amazon DynamoDB** (que dispara **DynamoDB Streams → Lambda → AWS WebSocket `wss://`**), recomendaciones **Top-3 reales** (excluyendo cupones y carga sintética), métricas de lag/offsets, prueba de carga y administración de tópicos (retención 10 días) + inspector `.DLT`. |
| **`cupones-service`** | `8088` | Microservicio de cupones v1 (`DUOC10`), consumo en paralelo sobre Kafka (`cupones-retention-group`, `cupones-fraud-group`) y gestión DLQ/DLT. |
| **`lambda-dual-authorizer`** | AWS Lambda | Función `AuthorizerHandler` (Java 21) para API Gateway HTTP API v2.0 que verifica firma RS256 (JWKS), `iss` y `aud` tanto de **Microsoft Entra ID** como de **AWS Cognito**. |
| **`lambda-websocket`** | AWS Lambda | Funciones Python 3.12 (`pedidos360-ws-mensajero` y `pedidos360-ws-streams`) que conectan **DynamoDB Streams** con **AWS API Gateway WebSocket (`wss://`)** y la tabla `ConexionesWebSocket`. |

---

## 5. Topología de Mensajería y Streaming

### RabbitMQ HA (`rabbitmq` + `rabbitmq-2`)
- **Exchanges:** `orders.exchange` (`topic`) para coreografía de órdenes, `payments.direct.exchange` (`direct`, routing key `pago.procesado`) para confirmación de pagos, y `orders.dlx` / `payments.dlx` para mensajes fallidos.
- **Resiliencia:** ACK explícito, colas durables y Dead Letter Queues (`.dlq`) por consumidor (`stock-decrement.dlq`, `order-cart-clear.dlq`, `order-notifications.dlq`, `order-shipping.dlq`, `order-payments.dlq`, `order-payment-confirmed.dlq`, `shipping-dispatch.dlq`, `coupon-redemptions.dlq`, `cart-clear.dlq`).

### Apache Kafka HA (`kafka`, `kafka-2`, `kafka-3` + 3 Zookeepers)
- **Tópicos principales (`3` particiones, `replication-factor = 3`):**
  - `interacciones-user` (consumido en paralelo por `analytics-recommendations-service` y `cupones-service` mediante distintos *consumer groups*).
  - `payment-attempts` y `fraud-alerts` (detección antifraude y persistencia en `Pedidos360_AlertasFraude`).
- **Tolerancia a errores:** deserialización segura (`ErrorHandlingDeserializer`), reintentos con `ExponentialBackOffWithMaxRetries(2)` y publicación automática en tópicos `.DLT` inspeccionables/reprocesables desde la Consola TI.

---

## 6. Puesta en Marcha

### A. Desarrollo Local
```bash
cp .env.example .env
# Ajustar variables en .env (SPRING_PROFILES_ACTIVE=dev para entorno local sin IDaaS cloud)
docker compose up -d --build
```

### B. Despliegue en AWS en Alta Disponibilidad (HA)
1. Generar `.env` de forma guiada con el asistente (soporta `prod`, endpoint RDS o `postgres`, `DYNAMODB_ENDPOINT` vacío para usar DynamoDB real vía `LabInstanceProfile`, Entra ID, Cognito, Webpay y RabbitMQ):
   ```bash
   chmod +x configure-lab.sh
   ./configure-lab.sh
   ```
2. Levantar el stack completo con el overlay HA (`docker-compose.ha.yml`):
   ```bash
   docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build \
     postgres rabbitmq rabbitmq-2 zookeeper zookeeper-2 zookeeper-3 \
     kafka kafka-2 kafka-3 kafka-ui \
     pedidos-service productos-service carrito-service notifications-service \
     envios-service pagos-service analytics-recommendations-service cupones-service frontend
   ```
3. Verificar estado y paneles:
   - `docker compose ps`
   - **Kafka-UI:** `http://<HOST>:8090`
   - **RabbitMQ Management:** `http://<HOST>:15672` y `http://<HOST>:15673`

### C. Pruebas y Colección Postman
- **Suite unitaria e integración backend (9 módulos Maven):**
  ```bash
  mvn test -B
  ```
- La colección lista para importar con los flujos REST, API Gateway, Webpay Plus, Antifraude, Kafka Admin y RabbitMQ CRUD se encuentra en el workspace padre bajo `PostmanCollection/Pedidos360_Postman_Collection.json`.

---

## 7. Variables de Entorno Clave (`.env`)

| Variable | Propósito | Ejemplo |
|---|---|---|
| `SPRING_PROFILES_ACTIVE` | `prod` activa validación JWT/roles en Spring Security; `dev` permite pruebas locales abiertas | `prod` |
| `DB_HOST`, `DB_PORT`, `DB_NAME` | Host (`postgres` en Docker o endpoint Amazon RDS), puerto y base PostgreSQL | `postgres` / `5432` / `pedidos360` |
| `AWS_REGION`, `DYNAMODB_ENDPOINT` | Región AWS; vacío (`""`) conecta a Amazon DynamoDB real vía IAM Instance Profile | `us-east-1` / `""` |
| `JWT_ISSUER`, `JWT_AUDIENCE` | Issuer v2 y audiencia registrados en Microsoft Entra ID | `https://login.microsoftonline.com/<TENANT>/v2.0` |
| `COGNITO_USER_POOL_ID`, `COGNITO_CLIENT_ID`, `COGNITO_ISSUER` | Configuración del User Pool y App Client SPA de AWS Cognito | `us-east-1_xxxxx` |
| `WEBPAY_COMMERCE_CODE`, `WEBPAY_RETURN_URL` | Código de comercio de integración Transbank y URL de retorno en frontend | `597055555532` / `https://<API_GW>/pedidos` |
| `RABBITMQ_USER`, `RABBITMQ_PASS`, `RABBITMQ_ERLANG_COOKIE` | Credenciales y cookie compartida para unir `rabbitmq` y `rabbitmq-2` en clúster | `p360admin` |
| `MAIL_USERNAME`, `MAIL_PASSWORD` | Cuenta SMTP Gmail y App Password para envío de boletas | `<CORREO_SMTP>` |
| `CORS_ALLOWED_ORIGINS` | Orígenes HTTPS/HTTP autorizados (API Gateway, IP EC2, localhost) | `https://<ID>.execute-api.us-east-1.amazonaws.com` |

---

<div align="center">

*Nota: la infraestructura AWS opera sobre AWS Academy Learner Lab; las instancias pueden encontrarse detenidas entre sesiones de demostración.*

**Héctor Aguila** · [GitHub](https://github.com/HecAguilaV) · [Frontend](https://github.com/HecAguilaV/pedidos360-frontend)

</div>
