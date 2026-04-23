# Databricks notebook source
# DBTITLE 1,Install pytest dependencies
# MAGIC %pip install pytest pytest-cov --quiet

# COMMAND ----------

# DBTITLE 1,Restart Python for new packages
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Run full test suite (166 tests)
import os, shutil, sys, json

# ── Step 1: Copy project files to /tmp ────────────────────────
# Workspace filesystem blocks __pycache__, so pytest can't run there.
SRC_TESTS  = "/Workspace/Maven-market/maven-market/tests"
SRC_CODE   = "/Workspace/Maven-market/maven-market/src"
SRC_CONFIG = "/Workspace/Maven-market/maven-market/config"

DST_ROOT   = "/tmp/maven_tests"
DST_TESTS  = f"{DST_ROOT}/tests"
DST_CODE   = f"{DST_ROOT}/src"
DST_CONFIG = f"{DST_ROOT}/config"

# Clean up any leftover from previous runs (ignore permission errors
# from __pycache__ dirs created by other processes)
if os.path.exists(DST_ROOT):
    shutil.rmtree(DST_ROOT, ignore_errors=True)
# If rmtree couldn't fully delete, use a fresh name
if os.path.exists(DST_ROOT):
    import time
    DST_ROOT   = f"/tmp/maven_tests_{int(time.time())}"
    DST_TESTS  = f"{DST_ROOT}/tests"
    DST_CODE   = f"{DST_ROOT}/src"
    DST_CONFIG = f"{DST_ROOT}/config"

shutil.copytree(SRC_TESTS, DST_TESTS)
shutil.copytree(SRC_CODE, DST_CODE)
shutil.copytree(SRC_CONFIG, DST_CONFIG)
print(f"✅ Files copied to {DST_ROOT}/")

# ── Step 2: Create __init__.py files ──────────────────────────
for d in ["src", "src/utils", "src/bronze", "src/silver", "src/gold"]:
    init_path = os.path.join(DST_ROOT, d, "__init__.py")
    if not os.path.exists(init_path):
        with open(init_path, "w") as f:
            f.write("")
print("✅ __init__.py files created")

# ── Step 3: Recreate config_loader.py if missing ─────────────
cl_path = os.path.join(DST_CODE, "utils", "config_loader.py")
if not os.path.exists(cl_path):
    with open(cl_path, "w") as f:
        f.write(
            "import yaml\n\n"
            "def load_config(path):\n"
            "    with open(path, 'r') as f:\n"
            "        return yaml.safe_load(f)\n"
        )
    print("✅ config_loader.py recreated")
else:
    print("✅ config_loader.py already exists")

# ── Step 4: Recreate config.json if missing ───────────────────
cj_path = os.path.join(DST_CONFIG, "dev", "config.json")
if not os.path.exists(cj_path):
    os.makedirs(os.path.dirname(cj_path), exist_ok=True)
    with open(cj_path, "w") as f:
        json.dump({
            "mongodb": {
                "secret_scope": "maven-market-kv-scope",
                "secret_key_uri": "mongo-uri",
                "secret_key_db": "mongo-database",
                "collections": {"products": "products", "customers": "customers"},
            },
            "unity_catalog": {
                "catalog": "maven_market_catalog",
                "bronze_schema": "bronze",
                "silver_schema": "silver",
                "gold_schema": "gold",
            },
            "bronze_tables": {
                "products": "maven_market_catalog.bronze.products_raw",
                "customers": "maven_market_catalog.bronze.customers_raw",
            },
            "ingestion_metadata": {
                "source_system": "MongoDB Atlas",
                "environment": "dev",
            },
        }, f, indent=2)
    print("✅ config.json recreated")
else:
    print("✅ config.json already exists")

# ── Step 5: Patch conftest paths to /tmp ──────────────────────
conftest_path = os.path.join(DST_TESTS, "conftest.py")
with open(conftest_path, "r") as f:
    content = f.read()
content = content.replace(
    "/Workspace/Maven-market/maven-market/src", DST_CODE
).replace(
    "/Workspace/Maven-market/maven-market/config", DST_CONFIG
)
with open(conftest_path, "w") as f:
    f.write(content)
print("✅ conftest.py patched")

# ── Step 6: Prepare Python path ──────────────────────────────
sys.path.insert(0, DST_CODE)

# ── Step 7: Clear cached utils modules ────────────────────────
for name in list(sys.modules.keys()):
    if name.startswith("utils"):
        del sys.modules[name]
print("✅ Module cache cleared")

# ── Step 8: Run pytest in-process ─────────────────────────────
import pytest

print("\n" + "=" * 60)
print("RUNNING MAVEN MARKET TEST SUITE (166 tests)")
print("=" * 60 + "\n")

exit_code = pytest.main([
    DST_TESTS,
    "-v",
    "--tb=short",
    f"--cov={DST_CODE}/utils",
    "--cov-report=term-missing",
    "--no-header",
    "-p", "no:cacheprovider",
])

print(f"\n{'=' * 60}")
print(f"PYTEST EXIT CODE: {exit_code}")
if exit_code == 0:
    print("🎉 ALL TESTS PASSED")
else:
    print("❌ SOME TESTS FAILED")
print("=" * 60)