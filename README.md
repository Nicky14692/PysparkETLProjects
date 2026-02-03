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
│   │   └── sample_transform.py
│   └── generic_utilities/          # Shared utilities (writers, helpers)
│       └── writers.py              # Parquet/CSV write helpers
├── tests/                          # Unit tests
│   └── test_transformations.py
├── config/
│   ├── config.yaml                 # Default pipeline configuration
│   └── logging_config.py
├── data/
│   ├── raw/                        # Input data (place examples here)
│   └── processed/                  # Pipeline outputs
├── notebooks/                       # Exploration notebooks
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

input:
  type: "csv"
  path: "data/raw/"

output:
  type: "parquet"
  path: "data/processed/"
```

## Usage

Run the pipeline via Python (for local/dev). Example:

```bash
python -m src.main --config config/config.yaml \
  --loader csv --input-path data/raw/ --output-path data/processed/
```

Notes:
- For production runs use `spark-submit` with appropriate cluster settings.

## Tests

Run unit tests and coverage:

```bash
pytest tests/ -v --cov=src
```

## Cleanup / Optional

- A traceability utility was previously added and later removed from the active pipeline. If you want to remove leftover reference files (kept for reference), review `src/utils/` and delete as desired.

## Contributing

1. Create a feature branch
2. Implement and test your changes
3. Add/adjust unit tests
4. Open a pull request for review

---
If you want, I can also update README badges, add a quick start example dataset in `data/raw/`, or prepare a short CONTRIBUTING.md. Which would you like next?


