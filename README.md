# Uber Real-Time Data Engineering Pipeline

An end-to-end streaming data engineering project that models a ride-booking workload and processes ride events through an Azure data platform. The project brings together a Python/FastAPI producer, Azure Event Hubs, Azure Databricks, Azure Data Factory (ADF), and Azure Data Lake Storage Gen2 (ADLS Gen2).

The application generates synthetic ride-booking events and publishes them to Event Hubs. Databricks consumes the incoming events and processes them through a Medallion architecture—Bronze, Silver, and Gold—so that raw event data is progressively refined into analytics-ready datasets. ADF supports workflow orchestration and configuration-driven processing.

## Architecture

The diagram below shows the main components and the movement of ride data through the platform.

```mermaid
flowchart LR
    subgraph Producer["Event producer"]
        U["User"] --> WEB["FastAPI booking application"]
        WEB --> GEN["Python ride event generator"]
        GEN -->|JSON ride event| EH["Azure Event Hubs"]
    end

    subgraph Processing["Streaming and data processing"]
        EH -->|New events| DBX["Azure Databricks<br/>Streaming pipeline"]
        DBX --> BR["Bronze<br/>Raw events"]
        BR --> SI["Silver<br/>Cleansed and validated"]
        SI --> GO["Gold<br/>Curated business datasets"]
    end

    subgraph Storage["Azure data lake"]
        BR
        SI
        GO
        LAKE[("ADLS Gen2")]
        BR -.-> LAKE
        SI -.-> LAKE
        GO -.-> LAKE
    end

    ADF["Azure Data Factory<br/>Orchestration and workflow coordination"] -.-> DBX
    ADF -.-> LAKE
    GO --> BI["Analytics and reporting"]
```

### Component responsibilities

| Component | Responsibility |
|---|---|
| FastAPI | Provides the ride-booking interface and booking endpoint. |
| Python and Faker | Generates realistic synthetic ride records for the streaming workload. |
| Azure Event Hubs | Receives and buffers ride events published by the application. |
| Azure Databricks | Consumes incoming events and executes distributed streaming transformations. |
| ADLS Gen2 | Stores the data lake layers and their processed datasets. |
| Azure Data Factory | Coordinates supporting workflows and configuration-driven pipeline activities. |
| Power BI / analytics tools | Can consume curated Gold datasets for reporting and analysis. |

## Data flow

1. **Generate a ride event** – A user submits a booking through the FastAPI application. The Python generator creates a synthetic ride record with ride, passenger, driver, vehicle, location, timing, fare, payment, and status attributes.
2. **Publish the event** – The application serializes the record as JSON and sends it to the configured Azure Event Hub.
3. **Consume incoming events** – The Databricks streaming pipeline reads events from Event Hubs. Processing is initiated as new data arrives, rather than relying solely on a manually triggered batch run.
4. **Bronze – retain the source data** – Incoming events are landed in the raw layer in ADLS Gen2. This layer preserves the source data for traceability and downstream processing.
5. **Silver – standardize and validate** – Databricks transformations refine the raw records. Typical processing includes schema handling, data type standardization, null and invalid-value handling, and duplicate management where implemented.
6. **Gold – prepare for analytics** – Curated datasets are shaped for business analysis, such as ride activity, fare and revenue analysis, payment patterns, cancellation trends, and geographic performance.
7. **Orchestrate supporting workflows** – ADF coordinates the relevant pipeline activities and supporting data workflows. Databricks is responsible for the Spark-based data processing, while ADLS Gen2 provides persistent storage.

## Medallion architecture

| Layer | Objective | Data content |
|---|---|---|
| **Bronze** | Preserve incoming data | Raw ride events and source-level attributes |
| **Silver** | Improve data quality and consistency | Standardized, validated and refined ride records |
| **Gold** | Support business consumption | Curated datasets and analytical aggregates |

Separating ingestion, refinement, and business-level datasets makes the pipeline easier to maintain and provides a clear foundation for data quality checks, replay, and downstream reporting.

## Technology stack

| Area | Technology | Usage |
|---|---|---|
| Application | Python, FastAPI, Uvicorn | Ride-booking application and API |
| Test data | Faker | Synthetic passenger, driver, and trip attributes |
| Event ingestion | Azure Event Hubs | Event streaming and buffering |
| Processing | Azure Databricks, Apache Spark / PySpark | Streaming ingestion and transformations |
| Orchestration | Azure Data Factory | Workflow coordination |
| Storage | Azure Data Lake Storage Gen2 | Bronze, Silver, and Gold storage |
| Configuration | python-dotenv | Local environment configuration |
| Templates | Jinja2 | Booking and confirmation pages |

## Repository layout

```text
Uber_Data_Engineer_Project/
├── api.py                 # FastAPI application and booking routes
├── connection.py          # Azure Event Hubs producer integration
├── data.py                # Synthetic ride-event generation
├── files_array.json       # List of mapping/configuration JSON files
├── requirements.txt       # Python dependencies
├── pyproject.toml          # Project and environment configuration
├── templates/
│   ├── home.html           # Ride-booking page
│   └── confirmation.html   # Booking confirmation page
├── Data/                  # Project data and supporting assets
├── DataBricks/            # Databricks project assets
└── README.md
```

The repository also contains the Azure-side project assets in the `Data` and `DataBricks` directories. Refer to those folders for the corresponding implementation files and configuration.

## Ride event structure

The generator produces a structured JSON record. The main data domains include:

| Domain | Representative attributes |
|---|---|
| Identifiers | `ride_id`, `confirmation_number`, passenger, driver and vehicle IDs |
| Passenger and driver | Names, contact details and driver rating |
| Vehicle | Vehicle type, make, model, colour and registration |
| Locations | Pickup/drop-off address, city, latitude and longitude |
| Trip | Distance, duration, booking, pickup and drop-off timestamps |
| Fare | Base fare, distance fare, time fare, surge multiplier, tip and total fare |
| Payment and outcome | Payment method, ride status and cancellation reason |

The generator uses Faker to create synthetic records. It includes Indian city reference data and fare values represented in INR. The generated records are sample data and do not represent actual customer or trip information.

## Run the event producer locally

### Prerequisites

- Python 3.12 or later
- An Azure Event Hubs namespace and Event Hub
- An Event Hubs connection string with permission to send events
- Access to the Azure Databricks workspace and ADLS Gen2 resources used by the downstream pipeline
- Azure Data Factory access if you intend to run the orchestration workflows

### 1. Clone the repository

```bash
git clone https://github.com/swapniltake1/Uber_Data_Engineer_Project.git
cd Uber_Data_Engineer_Project
```

### 2. Create a virtual environment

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

Replace the placeholders with the values from your Azure Event Hubs configuration. Do not commit the `.env` file, connection strings, access keys, or other secrets to source control.

### 5. Start the application

```bash
uvicorn api:app --reload
```

Open the booking application at:

- Booking page: http://127.0.0.1:8000/
- API documentation: http://127.0.0.1:8000/docs

Use the booking page to submit a ride. The application generates a ride record and attempts to publish it to the configured Event Hub. The Databricks and Azure services must be configured and running separately for downstream processing.

## Configuration and Azure deployment

The local producer requires the Event Hubs settings described above. The Azure processing environment additionally requires the relevant Databricks, Event Hubs, ADLS Gen2, and ADF connections and permissions to be configured in Azure.

The `files_array.json` file maintains the names of the mapping JSON assets used by the project. Keeping these names in a configuration file allows pipeline activities to refer to a maintained list rather than duplicating file names across pipeline definitions.

For deployment, verify that:

- Databricks has the required Event Hubs and ADLS Gen2 access.
- The streaming pipeline has a persistent checkpoint location configured.
- ADF linked services, datasets, parameters, and triggers reference the intended Azure resources.
- Storage paths for Bronze, Silver, and Gold are consistent across the processing jobs.
- Secrets are supplied through secure service configuration or a secret scope rather than embedded in notebooks or pipeline definitions.

## Engineering considerations

The project brings together several practical data engineering patterns:

- Event-driven ingestion using Azure Event Hubs.
- Streaming data consumption and distributed processing in Databricks.
- Layered data refinement with the Bronze, Silver, and Gold model.
- Separation of application-side event production from cloud-side processing.
- Workflow coordination with Azure Data Factory.
- Centralized lake storage using ADLS Gen2.
- Configuration-driven handling of mapping file names.
- Synthetic data generation for repeatable development and demonstration.

## Author

**Swapnil Take**

- GitHub: [swapniltake1](https://github.com/swapniltake1)
- Project repository: [Uber Real-Time Data Engineering Pipeline](https://github.com/swapniltake1/Uber_Data_Engineer_Project)

---

If you have feedback or suggestions, feel free to open an issue in the repository.
