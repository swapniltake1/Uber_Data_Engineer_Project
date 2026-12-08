# Uber Real-Time Data Engineering Project

A Python-based real-time ride-booking data generator that simulates Uber-style ride events and publishes them to **Azure Event Hubs**. The project includes a lightweight **FastAPI** web application for triggering ride bookings, plus synthetic Indian ride data generated with **Faker**.

## Project Overview

This project demonstrates a basic event-driven data engineering workflow:

1. A user opens the ride-booking page served by FastAPI.
2. The user selects **Book a Ride**.
3. Python generates a synthetic ride record with passenger, driver, vehicle, location, trip, fare, payment, and ride-status details.
4. The record is serialized as JSON and sent to an Azure Event Hub using the Azure Event Hubs Python SDK.
5. The application displays a ride confirmation page.

The generated records use Indian cities, Indian-style contact details, INR fares, and simulated pickup/drop-off coordinates. All generated records are synthetic.

## Architecture

```text
User / Browser
      |
      v
FastAPI Web Application
      |
      v
Ride Data Generator (Faker + Python)
      |
      v
JSON Ride Event
      |
      v
Azure Event Hubs
```

## Technology Stack

- **Python** – application logic and synthetic data generation
- **FastAPI** – web application and HTTP endpoints
- **Uvicorn** – ASGI development server
- **Azure Event Hubs** – event ingestion
- **azure-eventhub** – Python producer SDK
- **Faker** – synthetic passenger, driver, and address data
- **Jinja2** – HTML templates
- **python-dotenv** – environment-variable configuration

## Repository Structure

```text
Uber_Data_Engineer_Project/
├── api.py                    # FastAPI application and booking routes
├── connection.py             # Azure Event Hubs producer integration
├── data.py                   # Synthetic ride data generation
├── requirements.txt          # Python dependencies
├── templates/
│   ├── home.html             # Ride booking page
│   └── confirmation.html     # Booking confirmation page
└── README.md
```

## Prerequisites

- Python 3.9 or later
- An Azure subscription
- An Azure Event Hubs namespace
- An Event Hub created inside the namespace
- An Event Hubs connection string with permission to send events

## Setup and Installation

### 1. Clone the repository

```bash
git clone https://github.com/swapniltake1/Uber_Data_Engineer_Project.git
cd Uber_Data_Engineer_Project
```

### 2. Create and activate a virtual environment

**Windows (PowerShell)**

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

### 4. Configure Azure Event Hubs

Create a `.env` file in the project root and add your Event Hubs settings:

```env
CONNECTION_STRING="Endpoint=sb://<your-namespace>.servicebus.windows.net/;SharedAccessKeyName=<your-policy>;SharedAccessKey=<your-key>"
EVENT_HUBNAME="<your-event-hub-name>"
```

Replace the placeholders with your actual Azure values. Keep `.env` private: do not commit connection strings, access keys, or other credentials to GitHub.

## Run the Application

Start the FastAPI application from the project root:

```bash
uvicorn api:app --reload
```

Open the application in your browser:

- Home page: http://127.0.0.1:8000/
- API documentation: http://127.0.0.1:8000/docs

Click **Book a Ride** on the home page to generate a ride event and attempt to publish it to Azure Event Hubs.

## Event Data

Each generated ride event includes fields such as:

| Category | Example fields |
|---|---|
| Ride identifiers | `ride_id`, `confirmation_number` |
| Passenger and driver | `passenger_name`, `driver_name`, ratings and contact details |
| Vehicle | `vehicle_type_id`, `vehicle_model`, `license_plate` |
| Locations | Pickup/drop-off addresses, cities, latitude and longitude |
| Trip details | `distance_km`, `duration_minutes`, timestamps |
| Fare | `base_fare`, `distance_fare`, `surge_multiplier`, `total_fare` |
| Payment and status | `payment_method`, `ride_status`, `cancellation_reason` |

The generator uses a selection of Indian cities, including Mumbai, Delhi, Bengaluru, Hyderabad, Chennai, Kolkata, Pune, Ahmedabad, Jaipur, and Chandigarh.

## Configuration Notes

- The application expects `CONNECTION_STRING` and `EVENT_HUBNAME` to be available as environment variables.
- The Event Hubs connection string must have **Send** permission.
- Run Uvicorn from the repository root so the `templates` directory and Python modules can be resolved.
- The current application publishes an event when the booking route is called. A downstream consumer, data lake, transformation layer, or analytics dashboard is not included in the documented application flow.

## Future Enhancements

- Add an Azure Event Hubs consumer to process incoming ride events.
- Store raw events in Azure Data Lake Storage Gen2.
- Build Bronze, Silver, and Gold data layers using Azure Databricks or Azure Synapse.
- Add data validation, schema management, and automated tests.
- Add monitoring, structured logging, retries, and dead-letter handling.
- Build Power BI dashboards for ride and revenue analytics.

## Learning Outcomes

- Building a simple event-driven application with FastAPI
- Generating realistic synthetic datasets with Python
- Publishing JSON events to Azure Event Hubs
- Managing application configuration with environment variables
- Understanding the producer side of a real-time data pipeline

## Author

**Swapnil Take**

GitHub: [swapniltake1](https://github.com/swapniltake1)

---

If you find this project useful, feel free to ⭐ the repository.
