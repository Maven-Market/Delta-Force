import pytest
from src.utils.config_loader import load_config # Assuming this is your function name

def test_config_loading():
    # Simple test to see if your config loader returns a dict
    # This ensures your CI/CD fails if you break the loader
    cfg = load_config("config/dev/dev_config.yaml")
    assert isinstance(cfg, dict)
    assert "database" in cfg # change this to a key you actually have