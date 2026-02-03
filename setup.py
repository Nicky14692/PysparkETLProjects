from setuptools import setup, find_packages

setup(
    name="pyspark-etl-projects",
    version="0.1.0",
    description="PySpark Data Engineering ETL Projects",
    author="Data Engineering Team",
    author_email="team@example.com",
    packages=find_packages(),
    python_requires=">=3.8",
    install_requires=[
        "pyspark>=3.5.0",
        "pandas>=2.1.4",
        "python-dotenv>=1.0.0",
        "pyyaml>=6.0.1",
    ],
    extras_require={
        "dev": [
            "pytest>=7.4.3",
            "pytest-cov>=4.1.0",
        ],
    },
)
