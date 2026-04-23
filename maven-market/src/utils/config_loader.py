import yaml


def load_config(config_path: str) -> dict:
    """Load a YAML configuration file and return it as a dictionary."""
    with open(config_path, "r") as f:
        return yaml.safe_load(f)
