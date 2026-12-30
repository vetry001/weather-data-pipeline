# Real-Time Weather Analytics Platform

**Technologies:** Python, Open-Meteo, Apache Kafka, Apache Spark Structured Streaming, PostgreSQL, Streamlit, Docker, GitHub

## 1. Project objective
Build a near-real-time weather analytics platform that collects current weather observations for multiple cities, streams them through Kafka, transforms them with Spark, stores them in PostgreSQL, and presents interactive trends in Streamlit.

**Portfolio outcome:** Demonstrate an end-to-end data engineering pipeline with ingestion, messaging, stream processing, data quality, persistence, visualization, and deployment considerations.

## 2. Architecture and responsibilities

1. **Open-Meteo API:** Source of weather observations.
2. **Python producer:** Polls the API on a schedule, standardizes fields, and publishes JSON events.
3. **Apache Kafka:** Buffers events in a weather topic so producers and processors are decoupled.
4. **Spark Structured Streaming:** Consumes Kafka messages, validates and enriches them, and calculates analytics.
5. **PostgreSQL:** Stores historical observations and derived aggregates.
6. **Streamlit:** Reads PostgreSQL to display current conditions, charts, city comparisons, and freshness indicators.

**Data flow:** Weather API → Python → Kafka → Spark → PostgreSQL → Streamlit.

Kafka does not call the API directly. Spark reads Kafka; Streamlit reads PostgreSQL. This is near-real-time polling, not direct sensor streaming.

## 3. Initial scope
- **Cities:** New York, Chicago, Boston, Dallas, Seattle.
- **Poll interval:** Every 5 minutes initially, subject to API limits and actual observation update frequency.
- **Fields:** City, observation timestamp (UTC), ingestion timestamp (UTC), temperature (°C), relative humidity (%), wind speed (km/h), weather code.
- **Derived fields:** Temperature category and data freshness.
- **Analytics:** Latest reading per city, temperature history, average temperature by city, and configurable high-temperature alerts.
- **Out of scope for MVP:** Forecast modeling, paid weather feeds, mobile app, production-scale Kafka cluster, and guaranteed 24/7 free hosting.

## 4. Proposed repository structure

- **README.md:** Project overview, architecture, setup, and demonstration.
- **docs/:** Architecture, data contract, design decisions, deployment notes, and screenshots.
- **producer/:** API client and Kafka producer.
- **spark/:** Streaming transformations and database sink.
- **db/:** Schema and migration files.
- **dashboard/:** Streamlit application.
- **tests/:** Unit and integration tests.
- **scripts/:** Local startup, topic creation, and verification utilities.
- **docker-compose.yml:** Local Kafka and PostgreSQL services.
- **requirements files:** Python dependencies.
- **.env.example:** Non-secret configuration template.
- **.gitignore:** Exclude secrets, virtual environments, and checkpoints.

## 5. Implementation phases

### Phase 1: Environment and API ingestion
**Tasks**
- Verify Mac prerequisites: Python, Docker, Git, and a Spark-compatible Java installation.
- Create repository structure and virtual environment.
- Select Open-Meteo current-weather endpoint and check free-use terms.
- Retrieve sample responses for five cities.
- Define a consistent JSON event contract with units, timestamps, and required fields.
- Add request timeout, retry/backoff, and basic logging.

**Deliverable:** Repeatable API ingestion with validated sample events.

**Done when:** Each city returns a normalized observation; errors are logged without stopping all cities.

### Phase 2: Kafka ingestion
**Tasks**
- Run a single Kafka broker locally with Docker Compose.
- Create a `weather.raw` topic.
- Configure Python producer to publish one event per city, keyed by city.
- Set polling interval and delivery acknowledgments.
- Inspect messages using a Kafka consumer and test broker interruption/recovery.

**Deliverable:** Weather observations arriving in Kafka.

**Done when:** Five cities publish successfully per polling cycle and messages can be consumed.

### Phase 3: Spark stream processing
**Tasks**
- Configure Spark Structured Streaming and Kafka connector.
- Subscribe to `weather.raw`.
- Parse JSON, enforce schema, and validate ranges and required fields.
- Normalize timestamps and create temperature categories.
- Define handling for malformed, missing, and duplicate observations.
- Add checkpointing for restart/replay recovery.
- Plan event-time window aggregates for hourly metrics.

**Deliverable:** Reliable streaming transformations with observable outputs.

**Done when:** Valid messages are transformed, bad records are accounted for, and a restarted job resumes from checkpoints.

### Phase 4: PostgreSQL persistence
**Tasks**
- Run PostgreSQL locally in Docker.
- Design observations table with a unique city-plus-observation-time key.
- Add indexes for city/time dashboard queries.
- Write Spark micro-batches with idempotent upsert behavior.
- Create queries/views for latest conditions and trends.
- Test replay, duplicate messages, and database outage recovery.

**Deliverable:** Queryable historical weather data.

**Done when:** New observations appear in SQL, duplicates do not create duplicate rows, and restart behavior is verified.

### Phase 5: Streamlit dashboard
**Tasks**
- Connect Streamlit to PostgreSQL with secure configuration.
- Display latest readings and observation timestamps for each city.
- Add city filters, temperature time-series charts, and city comparisons.
- Add humidity/wind metrics, configurable temperature alerts, and freshness status.
- Add refresh controls and clear empty/error states.

**Deliverable:** Interactive local weather analytics dashboard.

**Done when:** Dashboard updates from stored observations and handles missing/stale data clearly.

### Phase 6: Quality, testing, and documentation
**Tasks**
- Unit-test API normalization, schema validation, and temperature categories.
- Integration-test producer → Kafka → Spark → PostgreSQL.
- Verify restarts, replay, duplicates, API failures, and malformed messages.
- Add logs, useful metrics, and a troubleshooting guide.
- Document architecture, data contract, setup steps, sample queries, and screenshots.
- Push the project to GitHub without credentials.

**Deliverable:** Demonstrable, documented portfolio repository.

**Done when:** A new developer can follow the README and reproduce the local pipeline.

### Phase 7: Deployment and public sharing
**Option A: Local-first, no software license fees**
- Run Kafka, Spark, and PostgreSQL on the Mac; Streamlit runs locally.
- Limitation: Processing stops when the Mac is off.

**Option B: Public dashboard, local ingestion**
- Keep Kafka/Spark on the Mac.
- Use a securely accessible hosted PostgreSQL database and deploy Streamlit on Streamlit Community Cloud, subject to provider quotas and availability.
- Limitation: Public dashboard can show stored data while local ingestion is offline, but fresh data stops arriving.

**Option C: Always-on cloud pipeline**
- Host the producer, Kafka, Spark, PostgreSQL, and dashboard on suitable cloud services.
- Configure Kafka advertised listeners, networking, authentication/TLS, secrets, persistence, and monitoring.
- Limitation: Always-on infrastructure may incur costs; free hosting is not guaranteed.

**Recommended sequence:** Complete and validate Option A, then publish a dashboard with Option B if suitable. Evaluate Option C only if continuous cloud ingestion is required.

## 6. Data quality and reliability design
- Preserve both observation time and ingestion time.
- Enforce numeric ranges and required fields; document units.
- Avoid duplicate database records using a stable business key and idempotent writes.
- Keep Spark checkpoints in persistent storage.
- Plan a dead-letter path for invalid events.
- Make API retries bounded and respect rate limits.
- Distinguish stale data from missing data in the dashboard.
- Keep credentials out of Git and use encrypted connections for hosted services.

## 7. Milestones and suggested schedule

| Milestone | Estimated effort | Evidence of completion |
|---|---:|---|
| API ingestion and project setup | 1 day | Normalized events for five cities |
| Kafka producer and topic | 1 day | Events visible in topic |
| Spark streaming transformations | 1–2 days | Validated processed stream |
| PostgreSQL persistence | 1 day | Queryable observations, replay test |
| Streamlit dashboard | 1–2 days | Working charts and filters |
| Testing, README, demo | 1–2 days | Reproducible local demo |
| Optional public deployment | 1–2 days | Shareable dashboard URL |

**Estimated MVP:** About 6–9 focused development days, excluding optional public deployment and unexpected setup issues.

## 8. Definition of project completion
- [ ] Five cities ingested automatically at a configured interval.
- [ ] Kafka producer publishes and consumer reads the weather topic.
- [ ] Spark validates, enriches, and processes incoming events.
- [ ] PostgreSQL stores historical observations without duplicate keys.
- [ ] Streamlit displays latest readings and trends.
- [ ] Restart/replay and basic failure cases are tested.
- [ ] Setup, architecture, data contract, and screenshots are documented.
- [ ] Code is committed to GitHub without secrets.
- [ ] Optional public dashboard deployed if desired.

## 9. Key decisions to finalize during implementation
1. Final city list and polling interval.
2. Exact alert thresholds and aggregation windows.
3. Local-only versus public dashboard hosting.
4. Hosted database provider and free-tier limits, if deployed.
5. Whether 24/7 cloud processing is worth the hosting cost.

## 10. Expected final deliverables
- GitHub repository with organized source code and documentation.
- Running local end-to-end streaming pipeline.
- PostgreSQL tables containing weather history and analytics.
- Streamlit dashboard with charts and city filters.
- Demo screenshots and a short architecture explanation.
- Optional public dashboard URL.
