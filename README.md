# MongoDB to Snowflake Data Pipeline

A comprehensive data pipeline that extracts data from MongoDB and loads it into Snowflake using Dagster, containerized with Docker, orchestrated with Kubernetes, and deployed via CI/CD.

## Architecture

- **Extraction**: MongoDB (sample dataset)
- **Transformation**: Dagster assets with pandas
- **Loading**: Snowflake data warehouse
- **Orchestration**: Dagster
- **Containerization**: Docker
- **Deployment**: Kubernetes
- **CI/CD**: GitHub Actions

## Quick Start

1. **Clone the repository**
   ```bash
   git clone <repo-url>
   cd mongodb-to-snowflake-pipeline
   ```
