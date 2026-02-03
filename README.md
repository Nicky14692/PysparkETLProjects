# PySpark ETL Projects

A scalable data engineering project template for building ETL pipelines using PySpark.

## Project Structure
# PySpark ETL Projects

A scalable data engineering project template for building ETL pipelines using PySpark.

## Overview

This repository contains a modular, configuration-driven PySpark ETL framework organized for easy extension. It includes loaders, transformations, and writers, plus example tests and configuration.

## Requirements

- Python 3.10+ (or the version compatible with your PySpark distribution)
- Java (JDK) installed for Spark
- See `requirements.txt` for Python dependencies

## Setup

1. Clone the repository:

```bash
git clone <repository-url>
cd PysparkETLProjects
```

2. Create a virtual environment:
```bash
python -m venv venv
source venv/bin/activate
```

3. Install dependencies:

```bash
pip install -r requirements.txt
```

4. (Optional) Install the package in editable mode:

```bash
pip install -e .
```

## Project Structure

```
PysparkETLProjects/
├── src/
│   ├── __init__.py
│   ├── main.py                     # Main entry point (CLI)
│   ├── spark_utils.py              # Spark session utilities
│   ├── transformations/            # Data transformation functions
│   │   └── bnz_ingestion.py
│   └── generic_utilities/          # Shared utilities (writers,transformers, helpers)
│       └── writers.py              # Parquet/CSV write helpers
├── tests/                          # Unit tests
│   └── test_transformations.py
├── config/
│   ├── config.yaml                 # Default pipeline configuration
│   └── logging_config.py
├── data/
│   ├── raw/                        # Input data (place examples here)
│   └── processed/                  # Pipeline outputs
├── logs/                            # Application logs
├── requirements.txt                 # Python dependencies
├── setup.py
└── README.md
```

Notes:
- The active code lives under `src/`. Recent refactors placed some utilities under `src/generic_utilities/`.

## Configuration

Edit `config/config.yaml` to control Spark settings, input source, transformations, and output behavior. Example keys:

```yaml
spark:
  app_name: "PySpark ETL Pipeline"
  master: "local[*]"
  memory: "4g"

layers:
  type: "csv"
  path: "data/raw/"


```

## Usage

Run the pipeline via Python (for local/dev). Example:

```bash
python -m src.main --config config/config.yaml \
  --layer bronze 
```

Notes:
- For production runs use `spark-submit` with appropriate cluster settings.

## Tests

Run unit tests and coverage:

```bash
pytest tests/ -v --cov=src
```

## Contributing

1. Create a feature branch
2. Implement and test your changes
3. Add/adjust unit tests
4. Open a pull request for review




