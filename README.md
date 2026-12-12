# Uber Real-Time Data Engineering Pipeline

An end-to-end streaming data engineering project that captures ride-booking events, processes them with Azure Databricks, and organizes the results into analytics-ready data products. The solution combines a Python/FastAPI event producer, Azure Event Hubs, Azure Data Factory (ADF), Azure Data Lake Storage Gen2 (ADLS Gen2), and Databricks Lakeflow Declarative Pipelines.

The implementation covers both reference-data ingestion and real-time ride-event processing. It also includes a dimensional model with slowly changing dimensions (SCD Type 2), a ride fact table, and Gold-layer aggregates for reporting.

## Architecture

The architecture below reflects the components and processing paths currently represented in the repository.

```mermaid
flowchart LR
    subgraph Source["Data sources"]
        APP["FastAPI booking app"]
        GEN["Python / Faker ride generator"]
        MAP["Mapping JSON files<br/>GitHub repository"]
        APP --> GEN
    end

    subgraph Azure["Azure ingestion and storage"]
        EH["Azure Event Hubs"]
        ADF["Azure Data Factory<br/>Lookup + ForEach + Copy"]
        RAW[("ADLS Gen2<br/>raw / ingestion")]
        GEN -->|"JSON ride events"| EH
        MAP -->|"HTTP GET"| ADF
        ADF -->|"Copy mapping files"| RAW
    end

    subgraph DBX["Azure Databricks"]
        BRONZE["Bronze Delta tables<br/>reference data + initial rides"]
        STREAM["Lakeflow streaming ingestion<br/>Event Hubs via Kafka API"]
        STG["Bronze staging<br/>stg_rides"]
        SILVER["Silver OBT<br/>enriched ride records"]
        MODEL["Dimensional model<br/>SCD Type 2 dimensions<br/>SCD Type 1 fact"]
        GOLD["Gold data products<br/>revenue, driver, payment"]
        LIVE["Live rides table"]

        RAW --> BRONZE
        EH --> STREAM --> STG
        BRONZE --> STG
        STG --> SILVER --> MODEL
        MODEL --> GOLD
        MODEL --> LIVE
    end

    RAW -.->|"Lake storage"| LAKE[("ADLS Gen2")]
    BRONZE -.-> LAKE
    STG -.-> LAKE
    SILVER -.-> LAKE
    MODEL -.-> LAKE
    GOLD -.-> LAKE
    GOLD --> BI["Analytics / dashboards"]
    LIVE --> BI
```

### Platform components

| Component | Role in this implementation |
|---|---|
| FastAPI | Serves the ride-booking page and booking endpoint. |
| Python and Faker | Generates synthetic ride records for the event stream. |
| Azure Event Hubs | Receives ride events from the application. |
| Azure Data Factory | Reads the file manifest and copies the configured mapping JSON files from the GitHub raw-content endpoint into ADLS Gen2. |
| ADLS Gen2 | Holds the raw ingestion files and provides storage for the lakehouse data. |
| Databricks Lakeflow Declarative Pipelines | Defines streaming ingestion, staging, Silver transformations, dimensional tables, and Gold outputs. |
| Apache Spark / PySpark / SQL | Parses events, standardizes records, enriches rides, and builds analytical datasets. |

## Processing workflow

### 1. Generate and publish ride events

The FastAPI application provides a booking interface. When a booking is submitted, the Python generator creates a synthetic ride record containing identifiers, passenger and driver details, vehicle information, pickup and drop-off details, timestamps, fare components, payment method, and ride status.

The producer serializes the record as JSON and publishes it to the configured Azure Event Hub.

### 2. Ingest reference data with Azure Data Factory

The ADF pipeline uses a configuration-driven pattern:

1. A Lookup activity reads `files_array.json` from ADLS Gen2.
2. A ForEach activity iterates over the returned file list.
3. A Copy activity retrieves each JSON file from the repository's raw GitHub endpoint.
4. The files are written to the ADLS Gen2 `raw/ingestion` location.

This keeps the list of mapping files in one manifest instead of maintaining a separate copy activity for every file.

### 3. Load the Bronze layer

The `Notebooks/bronze_adls.ipynb` notebook loads the mapping datasets and initial ride data from the ADLS ingestion area into Bronze Delta tables under the `uber.bronze` schema.

The mapping datasets provide reference attributes used later to enrich ride records, including cities, payment methods, ride statuses, cancellation reasons, vehicle makes, and vehicle types.

### 4. Stream and stage ride events

The Databricks ingestion module, `uber_rides_ingest/transformations/ingest.py`, reads the Event Hubs stream through its Kafka-compatible endpoint. The incoming Kafka value is cast to a string and exposed as the raw ride payload.

The Silver staging module, `silver.py`, parses the JSON payload using an explicit Spark schema and appends both the initial ride data and incoming streaming records to `stg_rides`. It also standardizes booking, pickup, and drop-off timestamps and normalizes passenger and driver phone-number formats.

### 5. Build the Silver layer

The SQL transformation in `silver_obt.sql` creates the enriched `uber.silver.silver_obt` streaming table. It joins staged ride records with the Bronze reference tables to add descriptive attributes such as vehicle type, payment method, vehicle make, pickup and drop-off city, ride status, and cancellation reason.

The resulting table provides a consolidated ride-level view for downstream modeling.

### 6. Create the dimensional model

The `model.py` pipeline defines the core dimensions and fact table:

| Table | Modeling approach | Business grain / key |
|---|---|---|
| `dim_passenger` | SCD Type 2 | Passenger |
| `dim_driver` | SCD Type 2 | Driver |
| `dim_vehicle` | SCD Type 2 | Vehicle |
| `dim_location` | SCD Type 2 | Pickup or drop-off location |
| `dim_payment` | SCD Type 2 | Payment method |
| `dim_city` | SCD Type 2 | City |
| `dim_booking` | SCD Type 2 | Ride / booking |
| `fact` | SCD Type 1 | Ride |

Dimension changes are sequenced using the booking timestamp. The fact table stores ride measures and references to the associated passenger, driver, vehicle, city, and payment entities.

### 7. Publish Gold data products

The `gold.py` module defines consumption-oriented outputs:

| Gold dataset | Description |
|---|---|
| `uber.gold.agg_daily_city_revenue` | Daily ride volume, revenue, tips, average distance, and duration by pickup city. |
| `uber.gold.agg_driver_performance` | Driver-level ride volume, earnings, tips, distance, duration, and passenger ratings. |
| `uber.gold.agg_payment_mix` | Ride volume, revenue, tips, and surge metrics by payment method. |
| `uber.gold.rides_live` | Append-oriented ride feed intended for near-real-time serving and dashboards. |

The aggregate outputs are materialized views. The Gold transformations join dimensions using their current SCD Type 2 records to avoid multiplying fact rows across historical dimension versions.

## Repository structure

```text
Uber_Data_Engineer_Project/
├── Data/                              # Source mapping and ride JSON files
├── Notebooks/
│   ├── bronze_adls.ipynb              # Load source data into Bronze Delta tables
│   └── silver_obt.ipynb               # Silver OBT development and analysis
├── adf/
│   └── arm_template/                  # ADF ARM deployment templates and linked assets
├── uber_rides_ingest/
│   ├── transformations/
│   │   ├── ingest.py                  # Event Hubs / Kafka streaming source
│   │   ├── silver.py                  # JSON parsing and staging flows
│   │   ├── silver_obt.sql             # Enrichment joins for Silver OBT
│   │   ├── model.py                   # SCD dimensions and ride fact
│   │   └── gold.py                    # Gold aggregates and live rides
│   └── tests/
├── templates/
│   ├── home.html                      # Booking page
│   └── confirmation.html              # Booking confirmation page
├── api.py                             # FastAPI routes
├── connection.py                      # Event Hubs producer
├── data.py                            # Synthetic ride data generation
├── files_array.json                   # ADF mapping-file manifest
├── requirements.txt                   # Python dependencies
├── pyproject.toml                     # Python / Databricks project settings
├── uv.lock                            # Locked Python dependency versions
└── README.md
```

## Data domains

The generated ride records cover the following domains:

| Domain | Example attributes |
|---|---|
| Ride and booking | `ride_id`, `confirmation_number`, booking and trip timestamps |
| Passenger | Passenger ID, name, email, phone |
| Driver | Driver ID, name, rating, phone, licence |
| Vehicle | Vehicle ID, type, make, model, colour, registration |
| Journey | Pickup and drop-off addresses, coordinates, city IDs |
| Trip metrics | Distance and duration |
| Fare | Base fare, distance fare, time fare, surge multiplier, subtotal, tip, total fare |
| Payment and outcome | Payment method, ride status, cancellation reason |

The project uses synthetic data. It is intended for development, demonstration, and data engineering practice; it does not represent actual customer or trip activity.

## Analytics included

The Silver notebook includes exploratory queries for total rides and revenue, city-level revenue, monthly ride volume, ride status, and payment-method distribution. Its current report highlights the following observations from the notebook's dataset:

- 2,027 ride records were included in the reported analysis.
- 1,386 rides were completed and 641 were cancelled.
- The reported average fare was approximately 1,249.98, with an average rating of 2.96.
- Bengaluru was the leading city by revenue in the report, while the four payment methods had relatively balanced ride volumes.

These figures describe the sample dataset used when the notebook report was produced. They are not live production KPIs and will change when the source data changes.

## Run the event producer locally

### Prerequisites

- Python 3.12 or later
- An Azure Event Hubs namespace and Event Hub
- An Event Hubs connection string with send permission
- The downstream Databricks, ADLS Gen2, and ADF resources, if you want to run the full platform

### 1. Clone the repository

```bash
git clone https://github.com/swapniltake1/Uber_Data_Engineer_Project.git
cd Uber_Data_Engineer_Project
```

### 2. Create and activate a virtual environment

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**macOS / Linux**

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Configure Event Hubs

Create a `.env` file in the project root:

```env
CONNECTION_STRING="Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<policy-name>;SharedAccessKey=<key>"
EVENT_HUBNAME="<event-hub-name>"
```

Replace the placeholders with your Azure values. Keep `.env`, connection strings, SAS tokens, account keys, and other credentials out of source control.

### 5. Start the application

```bash
uvicorn api:app --reload
```

Open the following local endpoints:

- Booking page: http://127.0.0.1:8000/
- FastAPI interactive documentation: http://127.0.0.1:8000/docs

Submit a booking to generate a synthetic ride record and publish it to Event Hubs. The Azure data services and Databricks pipeline must be configured separately for downstream processing.

## Azure configuration notes

The repository contains ADF ARM templates under `adf/arm_template`. Review the parameter files and replace environment-specific values before deploying them to another subscription or environment.

Before running the end-to-end pipeline, confirm that:

- The ADF linked services can access the GitHub raw-content endpoint and the target ADLS Gen2 filesystem.
- The ADF manifest path and the configured source file names match the repository.
- Databricks has the required Event Hubs and ADLS Gen2 permissions.
- The Event Hubs namespace, Event Hub name, and connection settings match the streaming source configuration.
- The Databricks pipeline uses the intended catalog, schemas, and table names.
- Streaming checkpoints are stored in a persistent location appropriate for the target environment.
- Credentials are provided through secure configuration, secret scopes, or managed identity wherever supported.

## Security note

Do not commit credentials or time-limited access tokens to notebooks, JSON files, or source control. Use Databricks secrets, Azure Key Vault, managed identities, or another approved secret-management mechanism. If a credential has already been committed to a public repository, revoke or rotate it and remove the exposed value from the tracked source.

## Author

**Swapnil Take**

- GitHub: [swapniltake1](https://github.com/swapniltake1)
- Project: [Uber Real-Time Data Engineering Pipeline](https://github.com/swapniltake1/Uber_Data_Engineer_Project)
