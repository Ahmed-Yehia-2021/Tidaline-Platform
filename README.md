# Tidaline Maritime & Seismic Data Platform

> ITI Data Management Track: Graduation Project

An end-to-end data platform for **Tidaline** (Tidal + Line), a fictional logistics and energy infrastructure company focused on maritime operations and seismic risk monitoring. The platform combines a **data lake** (Hadoop/Hive medallion architecture) with a **real-time operational data store** (Snowflake) to power risk, vessel, trip and port dashboards in Power BI.

---

## Table of Contents

- [Business Context](#business-context)
- [Architecture](#architecture)
- [Data Sources](#data-sources)
- [Tech Stack](#tech-stack)
- [Pipeline Walkthrough](#pipeline-walkthrough)
- [Data Layers & Modeling](#data-layers--modeling)
- [Analytics & Dashboards](#analytics--dashboards)
- [Reliability & Engineering Practices](#reliability--engineering-practices)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Version Control Workflow](#version-control-workflow)
- [Team](#team)

---

## Business Context

Tidaline needs continuous visibility into port and vessel activity as well as real-time seismic events, in order to make strategic and safety-related decisions. The platform has to:

- Integrate sources that update **periodically** (ports, vessels) and in **real time** (seismic events).
- Serve **real-time dashboards** to the BI team without ever querying the operational (OLTP) database directly.
- Keep full **history** in a data lake and serve curated, business-ready data from a warehouse layer.
- Let the Health & Safety team identify **dangerous ports** and the **vessels heading toward them**, so routes can be changed.

## Architecture

```mermaid
flowchart LR
    P["Ports API - monthly CSV"]
    V["Vessels website - daily scraping"]
    S["Seismic Events API - real-time JSON"]
    SFTP["Linux SFTP server"]
    PG[("PostgreSQL")]
    K["Kafka"]
    SF[("Snowflake ODS")]
    PBI["Power BI"]

    subgraph LAKE["Data Lake - HDFS and Hive"]
        BR["Bronze"]
        SI["Silver"]
        GO["Gold"]
    end

    P -->|"1"| SFTP
    V -->|"2"| SFTP
    S -->|"3"| PG
    SFTP -->|"4"| BR
    PG -->|"5"| K
    K -->|"6"| SF
    SF -->|"7"| BR
    BR -->|"8"| SI
    SI -->|"9"| GO
    SF --> PBI
    GO --> PBI
```

The numbers on the arrows match the steps in the [Pipeline Walkthrough](#pipeline-walkthrough): 4 is the Airflow transfer, 5 is Debezium CDC, 6 is Spark Streaming, 7 is the daily Snowflake archive, 8 is Bronze to Silver, and 9 is Silver to Gold.

## Data Sources

| Source | Type | Format | Frequency | Description |
|---|---|---|---|---|
| **Ports Lookup API** | CSV over API | CSV | Monthly | Port metadata: codes, countries, geolocation, harbor details, supplies and communication channels |
| **Vessels website** | Web scraping | CSV | Daily | Vessel details, movements and estimated arrival, limited to Egyptian cargo and oil tanker vessels |
| **Seismic Events API** | REST | JSON | Real-time | Global seismic activity stream |

Vessel scraping respects the website's `robots.txt` rules.

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python (Pandas, requests, BeautifulSoup) |
| Landing zone | Linux SFTP server (jump node) |
| Operational DB | PostgreSQL |
| Change Data Capture | Debezium |
| Messaging | Apache Kafka |
| Processing | Apache Spark 4.1.1 / Scala 2.13 (batch and Structured Streaming) on YARN |
| Data lake | HDFS, Apache Hive (Bronze / Silver / Gold) |
| ODS | Snowflake |
| Orchestration | Apache Airflow |
| Reporting | Power BI |
| Containerization | Docker, Docker Compose |
| Versioning and CI | Git, GitHub, GitHub Actions |
| Planning | Trello |

## Pipeline Walkthrough

### 1. Data sources and generation layer

| Step | Job |
|---|---|
| 1 | Reads the ports CSV through the lookup API and writes it to the SFTP server (monthly) |
| 2 | Scrapes the vessels website for Egyptian cargo and oil tanker vessels and writes CSV files to the SFTP server (daily) |
| 3 | Long-running job that ingests real-time seismic events into PostgreSQL. Records are handled differently depending on the event's `action` field |

All ingestion jobs are containerized with Docker.

### 2. Extraction layer

| Step | Job |
|---|---|
| 4 | Airflow-scheduled job moving files from the SFTP server to HDFS (Bronze layer). The SFTP server acts as a small intermediate jump node |
| 5 | Debezium captures changes on the PostgreSQL seismic events table and publishes them to a Kafka topic, so the BI team never queries the OLTP system |

### 3. Processing and storage

| Step | Job |
|---|---|
| 6 | Spark Structured Streaming reads from Kafka and writes to the **Snowflake ODS** |
| 7 | Daily Spark job archives the data written to Snowflake into HDFS |
| 8 | Spark cleans Bronze data and writes it to the **Silver** (staging) layer |
| 9 | Spark applies business logic and writes **Gold** (business) layer tables |

## Data Layers & Modeling

| Layer | Purpose |
|---|---|
| **Bronze** | Raw data as ingested, partitioned and stamped with metadata columns (for example `insertion_date`) |
| **Silver** | Cleaned, typed and deduplicated staging data |
| **Gold** | Business-ready, dimensional model optimized for query speed and for new business requirements |
| **ODS (Snowflake)** | Near-real-time seismic events for live dashboards |

Data is partitioned appropriately in every layer, and pipelines are designed to be **idempotent** so backfills are safe.

## Analytics & Dashboards

The Power BI reports cover four business areas:

- **Risk analysis:** a live map (last 24 hours) of earthquakes and nearby ports, with a user-adjustable "close" distance. Clicking an earthquake lists nearby ports and vice versa. A historical version of the map is also available. Ports are classified as *safe*, *cautionary* or *dangerous*, and the Health & Safety team can filter dangerous ports and see the vessels headed to them.
- **Vessel analysis:** overview by vessel type, weight, size and reporting delay.
- **Trip analysis:** departure and arrival times, arrival delay, destination countries.
- **Port analysis:** worldwide port overview by country, depth, harbor size and type, shelter, and two derived ratings:
  - `supplies_rate` (Provisions, Fuel Oil, Diesel, Potable Water, Repairs): Excellent, Good, Limited or Unavailable
  - `comm_rate` (Radio, Telephone, Airport, Telefax): Excellent, Good, Limited or Unavailable

<!-- TODO: add dashboard screenshots, e.g. ![Risk map](docs/images/risk-map.png) -->

## Reliability & Engineering Practices

- **Logging and monitoring** for every script, with failure notifications to the support team
- **Recovery** strategy for failed jobs and **idempotent** loads for safe backfills
- **Orchestration** of batch jobs with Airflow; the seismic ingestion runs as a continuously running service
- **Reproducibility**: the whole stack runs through Docker Compose
- **CI/CD** with GitHub Actions for automated testing and deployment

## Repository Structure

<!-- TODO: adjust this tree to match the real repository layout -->

```text
.
├── ingestion/          # Ports, vessels and seismic ingestion jobs
├── airflow/            # DAGs and Airflow configuration
├── cdc/                # Debezium and Kafka connector configuration
├── spark/              # Streaming, archive, Silver and Gold Spark jobs
├── warehouse/          # Hive and Snowflake DDL, data model
├── docs/               # Project documentation and diagrams
├── docker-compose.yml
└── README.md
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- A Snowflake account (for the ODS)
- Power BI Desktop (to open the reports)

### Run

<!-- TODO: replace with the real commands and environment variable names -->

```bash
# 1. Clone the repository
git clone https://github.com/Ahmed-Yehia-2021/Tidaline-Platform.git
cd Tidaline-Platform

# 2. Configure environment variables (credentials, Snowflake account, API endpoints)
cp .env.example .env

# 3. Start the stack
docker compose up -d
```

## Version Control Workflow

- One feature branch per ticket or feature; each ticket is a GitHub issue with its commits linked to it
- Integration branches are used only for merging work together; `main` always holds a stable, working version
- Pull requests are reviewed for merge conflicts and missing documentation before merging
- GitHub Actions run tests and deployment automatically

## Team

<!-- TODO: add team member names and GitHub profiles -->

| Name | Role |
|---|---|
| Ahmed Yehia | TODO |
| TODO | TODO |
| TODO | TODO |
| TODO | TODO |
