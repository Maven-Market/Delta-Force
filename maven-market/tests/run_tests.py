# ============================================================
# run_tests.py — Maven Market Test Runner
# Usage: Run all cells in a Databricks notebook, or %run this file.
#
# IMPORTANT: Before running, install pytest:
#   %pip install pytest pytest-cov
#   %restart_python
#
# Strategy:
#   1. Copy test + src files to /tmp (workspace blocks __pycache__)
#   2. Recreate config_loader.py (workspace files don't always copy)
#   3. Run pytest.main() in-process to inherit the active Spark session
# ============================================================
import os, shutil, sys, json

# ── Step 1: Copy project files to /tmp ────────────────────────
SRC_TESTS  = "/Workspace/Maven-market/maven-market/tests"
SRC_CODE   = "/Workspace/Maven-market/maven-market/src"
SRC_CONFIG = "/Workspace/Maven-market/maven-market/config"

DST_ROOT   = "/tmp/maven_tests"
DST_TESTS  = f"{DST_ROOT}/tests"
DST_CODE   = f"{DST_ROOT}/src"
DST_CONFIG = f"{DST_ROOT}/config"

if os.path.exists(DST_ROOT):
    shutil.rmtree(DST_ROOT)

shutil.copytree(SRC_TESTS, DST_TESTS)
shutil.copytree(SRC_CODE, DST_CODE)
shutil.copytree(SRC_CONFIG, DST_CONFIG)

# ── Step 2: Create __init__.py & missing files ────────────────
for d in ["src", "src/utils", "src/bronze", "src/silver", "src/gold"]:
    init_path = os.path.join(DST_ROOT, d, "__init__.py")
    if not os.path.exists(init_path):
        with open(init_path, "w") as f:
            f.write("")

# Recreate config_loader.py (workspace file may not copy)
cl_path = os.path.join(DST_CODE, "utils", "config_loader.py")
if not os.path.exists(cl_path):
    with open(cl_path, "w") as f:
        f.write("import yaml\n\ndef load_config(path):\n    with open(path, \'r\') as f:\n        return yaml.safe_load(f)\n")

# Recreate config.json if missing
cj_path = os.path.join(DST_CONFIG, "dev", "config.json")
if not os.path.exists(cj_path):
    os.makedirs(os.path.dirname(cj_path), exist_ok=True)
    config_json = {
        "mongodb": {"secret_scope": "maven-market-kv-scope", "secret_key_uri": "mongo-uri",
                     "secret_key_db": "mongo-database",
                     "collections": {"products": "products", "customers": "customers"}},
        "unity_catalog": {"catalog": "maven_market_catalog", "bronze_schema": "bronze",
                          "silver_schema": "silver", "gold_schema": "gold"},
        "bronze_tables": {"products": "maven_market_catalog.bronze.products_raw",
                          "customers": "maven_market_catalog.bronze.customers_raw"},
        "ingestion_metadata": {"source_system": "MongoDB Atlas", "environment": "dev"}
    }
    with open(cj_path, "w") as f:
        json.dump(config_json, f, indent=2)

# ── Step 3: Update conftest paths ─────────────────────────────
conftest_path = os.path.join(DST_TESTS, "conftest.py")
with open(conftest_path, "r") as f:
    content = f.read()
content = content.replace(
    "/Workspace/Maven-market/maven-market/src",
    f"{DST_CODE}"
).replace(
    "/Workspace/Maven-market/maven-market/config",
    f"{DST_CONFIG}"
)
with open(conftest_path, "w") as f:
    f.write(content)

# ── Step 4: Run pytest ────────────────────────────────────────
sys.path.insert(0, DST_CODE)

# Clear cached utils modules
for name in list(sys.modules.keys()):
    if name.startswith("utils"):
        del sys.modules[name]

import pytest

exit_code = pytest.main([
    DST_TESTS,
    "-v",
    "--tb=short",
    f"--cov={DST_CODE}/utils",
    "--cov-report=term-missing",
    "--no-header",
    "-p", "no:cacheprovider",
])

print(f"\nPytest exit code: {exit_code}")
