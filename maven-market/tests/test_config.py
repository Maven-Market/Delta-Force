import pytest
import os

# Dynamic project root resolution
_test_dir = os.path.dirname(os.path.abspath(__file__))
_project_root = os.path.dirname(_test_dir)


def test_yaml_config_loading(yaml_config_path):
    """Test that the YAML config loads and has expected structure."""
    from utils.config_loader import load_config
    cfg = load_config(yaml_config_path)
    assert isinstance(cfg, dict)
    assert "catalog" in cfg, "YAML config must contain 'catalog' key"
    assert cfg["catalog"] == "maven_market_catalog"


def test_yaml_config_has_all_sections(yaml_config_path):
    """Test that YAML config has all required sections."""
    from utils.config_loader import load_config
    cfg = load_config(yaml_config_path)
    required_sections = ["catalog", "schemas", "paths", "checkpoints", "kafka", "secrets"]
    for section in required_sections:
        assert section in cfg, f"Missing required section: {section}"


def test_json_config_loading(json_config_path):
    """Test that the JSON config loads and has expected structure."""
    import json
    with open(json_config_path, "r") as f:
        cfg = json.load(f)
    assert isinstance(cfg, dict)
    assert "mongodb" in cfg, "JSON config must contain 'mongodb' key"
    assert "unity_catalog" in cfg, "JSON config must contain 'unity_catalog' key"


def test_json_config_bronze_tables(json_config_path):
    """Test that bronze table names are fully qualified."""
    import json
    with open(json_config_path, "r") as f:
        cfg = json.load(f)
    tables = cfg["bronze_tables"]
    for name, fqn in tables.items():
        assert fqn.startswith("maven_market_catalog.bronze."), \
            f"Table {name} must be fully qualified: {fqn}"
