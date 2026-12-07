# Weather Data Ingestion Pipeline – Apache Beam & RustFS

## Overview

This project demonstrates a simple data ingestion pipeline built with **Apache Beam**, running locally in Docker, and using **RustFS** as an S3-compatible object storage solution.

The pipeline retrieves historical weather data from the [Open-Meteo API](https://open-meteo.com/) for a list of world capitals and stores the results in an object storage bucket.

The project is designed to simulate a Google Cloud Dataflow workflow in a local environment, providing a hands-on introduction to distributed data processing and cloud-oriented data engineering concepts.

## Architecture

The project relies on two Docker containers orchestrated with Docker Compose:

- **Apache Beam**: Runs the Python ingestion pipeline and handles data processing.
- **RustFS**: Provides S3-compatible object storage to simulate a cloud data lake.

The overall workflow is:

1. Read the input CSV file from the object storage bucket.
2. Extract the list of capital cities and their geographic coordinates.
3. Query the Open-Meteo historical weather API for each city.
4. Retrieve the temperature recorded at 14:00 on January 15, 2025.
5. Collect and transform the API responses.
6. Write the results into a CSV file in the object storage bucket.

## Technologies

- **Python** – Pipeline development.
- **Apache Beam** – Data processing framework.
- **Google Cloud Dataflow** – Target execution model for distributed pipeline processing.
- **RustFS** – S3-compatible object storage.
- **Docker & Docker Compose** – Local infrastructure orchestration.
- **Open-Meteo API** – Historical weather data provider.

## Data Lake Structure

The project uses an object storage bucket named `beam-lake`.

The bucket contains the following files:

```text
beam-lake/
└── raw/
    ├── cities.csv
    └── weather_results.csv
```

### Input dataset

**File:** `raw/cities.csv`

This CSV file contains a list of world capitals and their geographic coordinates.

Example:

```csv
city,latitude,longitude
Paris,48.8566,2.3522
London,51.5072,-0.1276
Berlin,52.5200,13.4050
Madrid,40.4168,-3.7038
Tokyo,35.6762,139.6503
```

### Output dataset

**File:** `raw/weather_results.csv`

The pipeline generates a CSV file containing the weather information retrieved for each city.

Example:

```csv
city,latitude,longitude,date,time,temperature
Paris,48.8566,2.3522,2025-01-15,14:00,5.2
London,51.5072,-0.1276,2025-01-15,14:00,7.1
Berlin,52.5200,13.4050,2025-01-15,14:00,1.8
```

*Note: The temperatures above are illustrative examples.*

## Pipeline Configuration

The pipeline uses the Open-Meteo Historical Weather API.

**API endpoint:**

https://archive-api.open-meteo.com/v1/archive

The following parameters are used:

| Parameter | Value |
|---|---|
| Input bucket | `beam-lake` |
| Input file | `raw/cities.csv` |
| Output bucket | `beam-lake` |
| Output file | `raw/weather_results.csv` |
| Target date | `2025-01-15` |
| Target hour | `14:00` |
| Weather variable | `temperature_2m` |

For each city, the pipeline sends an API request using its latitude and longitude coordinates.

## Getting Started

### Prerequisites

Make sure the following tools are installed:

- Docker
- Docker Compose

### 1. Start the infrastructure

Launch both containers using Docker Compose:

```bash
docker compose up -d
```

This starts the Apache Beam environment and the RustFS object storage service.

### 2. Prepare the input data

Upload the `cities.csv` file to the `beam-lake` bucket, inside the `raw/` directory.

Make sure the bucket and the input file are available before running the pipeline.

### 3. Run the Apache Beam pipeline

Execute the Python pipeline from the Apache Beam container.

```bash
docker compose exec beam python pipeline.py
```

The pipeline reads the input dataset, queries the Open-Meteo API and writes the resulting weather data to object storage.

### 4. Check the output

Once the pipeline has completed successfully, the output file should be available at:

```text
s3://beam-lake/raw/weather_results.csv
```

You can inspect the generated file using the RustFS web interface or an S3-compatible client.

## Project Goals

This project aims to explore several Data Engineering concepts:

- Building a local data processing environment with Docker Compose.
- Developing ingestion pipelines with Apache Beam.
- Reading and writing data from S3-compatible object storage.
- Integrating external REST APIs into a data pipeline.
- Processing multiple independent API requests.
- Preparing a pipeline architecture that can be adapted to Google Cloud Dataflow.

## Possible Improvements

Several enhancements could be implemented to make the pipeline more robust and production-ready:

- Add retry mechanisms and exponential backoff for API requests.
- Implement error handling and logging.
- Use Apache Beam metrics to monitor API calls and processing statistics.
- Improve parallel processing and API request throughput.
- Separate raw and processed datasets into different data lake layers.
- Add data validation and quality checks.
- Deploy the pipeline to Google Cloud Dataflow.
