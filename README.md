# PySpark ETL Projects

A scalable data engineering project template for building ETL pipelines using PySpark.

## Project Structure

```
PysparkETLProjects/
├── src/                          # Source code
│   ├── __init__.py
│   ├── main.py                  # Main entry point
│   ├── spark_utils.py           # Spark session utilities
│   ├── transformations/         # Data transformation functions
│   │   ├── __init__.py
│   │   └── sample_transform.py
│   ├── loaders/                 # Data loading functions
│   │   ├── __init__.py
│   │   └── csv_loader.py
│   └── writers/                 # Data writing functions
│       ├── __init__.py
│       └── parquet_writer.py
├── tests/                        # Unit tests
│   ├── __init__.py
│   └── test_transformations.py
├── config/                       # Configuration files
│   ├── config.yaml              # Default configuration
│   └── logging_config.py         # Logging configuration
├── data/
│   ├── raw/                     # Input data
│   └── processed/               # Output data
├── notebooks/                    # Jupyter notebooks for exploration
├── logs/                         # Application logs
├── requirements.txt              # Python dependencies
├── setup.py                      # Package setup
└── README.md                     # This file
```

## Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd PysparkETLProjects
```

2. Create a virtual environment:
```bash
python -m venv venv
source venv/Scripts/activate  # On Windows
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Install the package in development mode:
```bash
pip install -e .
```

## Configuration

Edit `config/config.yaml` to customize your ETL pipeline settings:

```yaml
spark:
  app_name: "PySpark ETL Pipeline"
  master: "local[*]"
  memory: "4g"

input:
  path: "data/raw/"
  format: "csv"

output:
  path: "data/processed/"
  format: "parquet"
```

## Running the Pipeline

```bash
python src/main.py
```

## Running Tests

```bash
pytest tests/ -v --cov=src
```

## Development

This project follows standard Python conventions:
- Code formatting: Black (configured in pyproject.toml)
- Linting: Pylint
- Type hints: Optional but recommended

## Contributing

1. Create a feature branch
2. Make your changes
3. Add tests for new functionality
4. Submit a pull request

## License

MIT License
