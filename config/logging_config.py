import logging
import logging.config
import yaml
from pathlib import Path


def setup_logging(config_file: str = None, log_level: str = "INFO"):
    """
    Setup logging configuration from YAML file or use default configuration.
    
    Args:
        config_file: Path to YAML logging configuration file
        log_level: Default logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
    """
    if config_file and Path(config_file).exists():
        with open(config_file, "r") as f:
            config = yaml.safe_load(f)
            logging.config.dictConfig(config)
    else:
        # Default logging configuration
        logging.basicConfig(
            level=getattr(logging, log_level),
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            handlers=[
                logging.FileHandler("logs/etl_pipeline.log"),
                logging.StreamHandler()
            ]
        )
    
    return logging.getLogger(__name__)
