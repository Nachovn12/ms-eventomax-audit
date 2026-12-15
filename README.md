<a href="https://7dewsdyt7i.execute-api.us-east-1.amazonaws.com/kafka-ui/">
  <img src="docs/assets/eventomax-audit-banner.svg" alt="EventoMax — Auditoría y Trazabilidad" width="100%" />
</a>

> **Caso de Estudio 8:** Plataforma B2B de Producción y Montaje de Eventos &nbsp;|&nbsp; **Asignatura:** Desarrollo Cloud Native (`DSY1107`) &nbsp;|&nbsp; **Equipo:** Ignacio Valeria, Benjamín Flores, Benjamín Espinoza

## Propósito del Repositorio

`ms-eventomax-audit` mantiene la bitácora inmutable de auditoría de eventos de dominio de **EventoMax** y expone la línea de tiempo operativa para los roles `Admin` y `Auditor`:

- **Consumo Resiliente con Retry y DLT (`ProductionEventConsumer`):** Escucha `productions.events` (`group-id: audit-group`) bajo `@RetryableTopic` (3 intentos con tópicos `productions.events-audit-retry` y `productions.events-audit-dlt`), valida estrictamente el sobre (`schemaVersion=1.0`, `eventId`, `type`, `timestamp`, `actor`, `payload`) y persiste de forma idempotente en PostgreSQL preservando `traceId`, `correlationId` y `source`.
- **Streaming Bidireccional en `audit.timeline`:** Cada evento auditado válido se republica particionado por `productionId` hacia el tópico compactado `audit.timeline` y es consumido en tiempo real por `TimelineEventConsumer` (`audit-timeline-group`).
- **Consulta Cronológica Paginada:** Expone `GET /api/audit/timeline` con filtros por `actor`, `type` y rango horario ISO (`from` / `to`), protegiendo el servicio ante consultas fuera de rango (`InvalidDateRangeException`).

## Novedades del Examen Final Transversal (EFT)

- **EFT-03 / Concurrencia:** AUDIT_KAFKA_CONCURRENCY=3 y AUDIT_TIMELINE_KAFKA_CONCURRENCY=3 por defecto, grupos independientes audit-group y audit-timeline-group. AUDIT_RETRY_KAFKA_CONCURRENCY=1 limita los listeners de retry.
- **Distribución de carga:** tres consumidores por grupo para tres particiones, sin crear réplicas Docker adicionales. La asignación real depende del rebalanceo y las particiones disponibles.
- **Consistencia temporal:** la proyección production_timeline_snapshot protege frente a regresiones por eventos antiguos. El test monotonicSnapshotIgnoresOlderEventArrivingAfterNewerEvent espera el procesamiento real de la proyección antes de afirmar el estado, evitando una carrera entre consumidores.
- **Evidencia:** la suite comprueba distribución entre tres particiones y separación de hilos de retry. Embedded Kafka no sustituye la verificación del clúster multi-broker RF=3 en AWS.

## Accesos relacionados previstos (Demo AWS)

| Recurso | Enlace HTTPS | Acceso |
| :--- | :--- | :--- |
| **Apache Kafka UI** | [Abrir Kafka UI](https://7dewsdyt7i.execute-api.us-east-1.amazonaws.com/kafka-ui/) | LOGIN_FORM; acceso autorizado por red privada o túnel (tópicos y DLT) |
| **Swagger UI (Tag `Auditoría`)** | [Abrir Swagger UI](https://7dewsdyt7i.execute-api.us-east-1.amazonaws.com/swagger-ui/index.html) | Lectura pública · `Bearer <JWT>` roles `Admin`, `Auditor` |

## Endpoints Expuestos (`expose 8080`)

| Método | Ruta | Roles Autorizados (vía BFF) | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/audit/timeline?actor=&from=&to=&type=&page=0&size=50` | `Admin`, `Auditor` | Línea de tiempo paginada (`size` `1..200`) de eventos de auditoría registrados |
| `GET` | `/actuator/health`, `/actuator/info` | Interno | Sondeo de salud del contenedor |

## Base de Datos y Migraciones Flyway (`V1..V8`)

| Versión | Script | Evolución del Esquema |
| :--- | :--- | :--- |
| `V1` | `V1__init_audit_schema.sql` | Crea `processed_event` y `audit_event` con índices en `actor`, `type`, `event_timestamp` |
| `V2` | `V2__unique_audit_event.sql` | Restricción de unicidad sobre `event_id` en `audit_event` |
| `V3` | `V3__audit_timeline_index.sql` | Índice compuesto `idx_audit_event_timestamp_id` descendente |
| `V4` | `V4__add_trace_and_correlation_id_to_audit_event.sql` | Añade columnas `trace_id` y `correlation_id` |
| `V5` | `V5__add_source_to_audit_event.sql` | Añade columna `source` para origen del evento |
| `V6` | `V6__create_production_timeline_snapshot.sql` | Proyección del estado de producción |
| `V7` | `V7__add_actor_display_name_to_audit.sql` | Nombre visible del actor |
| `V8` | `V8__create_verified_actor_subject_alias.sql` | Alias verificado del sujeto de identidad |

## Stack Tecnológico

<table>
  <tr>
    <td align="center" width="20%">
      <img src="docs/assets/tech/spring-boot.svg" width="36" height="36" alt="Spring Boot" /><br />
      <strong>Java 25 · Boot 4.1.1</strong>
    </td>
    <td align="center" width="20%">
      <picture>
        <source media="(prefers-color-scheme: dark)" srcset="docs/assets/tech/apache-kafka-dark.svg" />
        <img src="docs/assets/tech/apache-kafka.svg" width="36" height="36" alt="Apache Kafka" />
      </picture><br />
      <strong>Kafka Streaming + DLT</strong>
    </td>
    <td align="center" width="20%">
      <img src="docs/assets/tech/postgresql.svg" width="36" height="36" alt="PostgreSQL" /><br />
      <strong>PostgreSQL · Flyway</strong>
    </td>
    <td align="center" width="20%">
      <img src="docs/assets/tech/microsoft.svg" width="36" height="36" alt="Microsoft Entra ID" /><br />
      <strong>Entra ID OAuth2</strong>
    </td>
    <td align="center" width="20%">
      <img src="docs/assets/tech/docker.svg" width="36" height="36" alt="Docker" /><br />
      <strong>Docker (512m)</strong>
    </td>
  </tr>
</table>

## Arquitectura del Módulo

```mermaid
flowchart TB
    KFK_IN[["Apache Kafka<br/>productions.events (audit-group)"]] --> PROD_C
    RETRY[["*-audit-retry · *-audit-dlt<br/>retry: concurrencia 1"]]
    KFK_TL[["Apache Kafka (compactado)<br/>audit.timeline"]]

    subgraph AUD["ms-eventomax-audit (:8080)"]
        direction LR
        PROD_C["ProductionEventConsumer<br/>(@RetryableTopic · traceId · concurrencia 3)"] --> PG[("PostgreSQL (V1..V8)<br/>audit_event · processed_event")]
        TL_C["TimelineEventConsumer<br/>(audit-timeline-group · concurrencia 3)"]
        TL_C --> SNAP[("production_timeline_snapshot")]
        CTRL["AuditController<br/>/api/audit/timeline"] --> PG
    end

    PROD_C -.->|"3 intentos fallidos"| RETRY
    PROD_C -->|"Key: productionId"| KFK_TL --> TL_C
    BFF["ms-eventomax-bff"] -->|"GET /api/audit/timeline"| CTRL
```

## Variables de Entorno y Verificación

| Variable | Ejemplo | Descripción |
| :--- | :--- | :--- |
| `DB_URL` / `DB_USER` / `DB_PASSWORD` | `jdbc:postgresql://<HOST>:5432/eventomax?currentSchema=audit` | Conexión PostgreSQL y esquema `audit` |
| `KAFKA_BOOTSTRAP_SERVERS` | `ec2-kafka:9092` | Brokers del clúster Apache Kafka |
| `AUDIT_KAFKA_ENABLED` | `true` (con Kafka activo) / `false` (solo consulta DB) | Habilita los consumidores y el reenvío a `audit.timeline` |
| `AUDIT_KAFKA_CONCURRENCY` | `3` | Hilos internos para `audit-group` en `productions.events` (`>= 1`, configurable) |
| `AUDIT_TIMELINE_KAFKA_CONCURRENCY` | `3` | Hilos internos para `audit-timeline-group` en `audit.timeline` (`>= 1`, configurable) |
| `AUDIT_RETRY_KAFKA_CONCURRENCY` | `1` | Hilos para listeners de retry `@RetryableTopic` (`>= 1`, evita multiplicar hilos) |
| `ENTRA_ISSUER_URI` / `ENTRA_AUDIENCE` | `https://login.microsoftonline.com/<TENANT>/v2.0` | Validación JWT Entra ID |

### Concurrencia Kafka, `@RetryableTopic` y pool PostgreSQL

* **Balanceo sin multiplicar hilos:** `ProductionEventConsumer` (`audit-group`) y `TimelineEventConsumer` (`audit-timeline-group`) configuran su concurrencia de forma independiente (`3` por defecto para las 3 particiones de `productions.events` y `audit.timeline`). `@RetryableTopic` fija explícitamente `concurrency` mediante `AUDIT_RETRY_KAFKA_CONCURRENCY` (`1` por defecto) y mantiene `autoStartDltHandler = "false"` (`0` hilos activos en DLT), evitando heredar `3` hilos adicionales en cada tópico de retry.
* **Concurrencia interna ≠ réplicas Docker:** estos parámetros crean hilos dentro de **un único contenedor**; si el total de consumidores en un grupo supera las 3 particiones del tópico, los consumidores sobrantes quedan ociosos.
* **Impacto en pool PostgreSQL y orden ante reintentos:** con ambos consumidores en `3` y retry en `1`, el uso teórico puede ser de **~6 conexiones** simultáneas a PostgreSQL y hasta **~8** si coinciden reintentos, dentro del pool HikariCP por defecto de **10 conexiones** (sujeto a carga efectiva, junto con endpoints REST y `mem_limit: 512m`). Ambas variables siguen siendo configurables por entorno (por ejemplo, bajar `AUDIT_TIMELINE_KAFKA_CONCURRENCY=1` si se requiere menor uso de BD). Ante un reintento no bloqueante, `production_timeline_snapshot` protege contra regresiones de estado mediante `WHERE EXCLUDED.last_occurred_at >= production_timeline_snapshot.last_occurred_at`.

```bash
# Ejecutar suite completa con PostgreSQL Testcontainers y Embedded Kafka
./mvnw -B -ntp verify

# Despliegue Docker (mem_limit: 512m)
docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build
```

## Evidencias de validación EFT

| Evidencia | Resultado |
| :--- | :--- |
| Integración | [PR #11](https://github.com/Nachovn12/ms-eventomax-audit/pull/11) |
| CI de referencia | [GitHub Actions 49473363205](https://github.com/Nachovn12/ms-eventomax-audit/actions/runs/49473363205) |
| Commit de código validado | [`2454ca2`](https://github.com/Nachovn12/ms-eventomax-audit/commit/2454ca243bbd8c017153351a308cc8e7f81b89e0) |
| Pruebas y build | 60/60 pruebas aprobadas, Docker Build, Smoke Test de salud, 401 sin JWT, runtime no root y reportes Surefire publicados. La prueba monotónica espera explícitamente el procesamiento de ambos consumidores. |

**Estado:** código integrado y probado en CI; despliegue definitivo y validación integral AWS pendientes. Las URLs de demo son referencias del entorno previsto, no disponibilidad confirmada.

[Runbook EFT de despliegue y rollback](https://github.com/Nachovn12/infra-eventomax/blob/7f8bb34ae5818439d9b4866bed1c334a799dd365/docs/RUNBOOK_COMPOSE_DESPLIEGUE.md) · [Infraestructura](https://github.com/Nachovn12/infra-eventomax)
