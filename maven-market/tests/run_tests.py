#!/usr/bin/env python3
# ============================================================
# run_tests.py — Maven Market Test Runner
#
# Run from cloud terminal:
#   cd /Workspace/Maven-market/maven-market
#   python tests/run_tests.py
# ============================================================
import subprocess, os, shutil, sys, json

# ── Step 0: Auto-install dependencies if missing ──────────────
def pip_install(package):
    """Install a package, handling Debian's externally-managed env."""
    cmd = [sys.executable, "-m", "pip", "install", package, "--quiet"]
    try:
        subprocess.check_call(cmd, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        subprocess.check_call(cmd + ["--break-system-packages"])

for pkg in ["pytest", "pytest-cov", "pyyaml"]:
    mod = pkg.replace("-", "_")
    try:
        __import__(mod)
    except ImportError:
        print(f"  Installing {pkg}...")
        pip_install(pkg)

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

# ── Step 2: Create __init__.py & recreate workspace files ─────
for d in ["src", "src/utils", "src/bronze", "src/silver", "src/gold"]:
    init_path = os.path.join(DST_ROOT, d, "__init__.py")
    if not os.path.exists(init_path):
        with open(init_path, "w") as f:
            f.write("")

cl_path = os.path.join(DST_CODE, "utils", "config_loader.py")
if not os.path.exists(cl_path):
    with open(cl_path, "w") as f:
        f.write(
            "import yaml\n\n"
            "def load_config(path):\n"
            "    with open(path, 'r') as f:\n"
            "        return yaml.safe_load(f)\n"
        )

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

# ── Step 3: Patch conftest paths to /tmp copies ───────────────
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

# ── Step 4: Prepare Python path & Spark session ──────────────
sys.path.insert(0, DST_CODE)

for name in list(sys.modules.keys()):
    if name.startswith("utils"):
        del sys.modules[name]

# Cloud terminal cannot use PySpark directly (no JVM gateway).
# Use Databricks Connect which talks to the cluster via Spark Connect.
spark = None
try:
    from databricks.connect import DatabricksSession
    spark = DatabricksSession.builder.getOrCreate()
    print("  Spark session created via Databricks Connect")
except Exception:
    pass

if spark is None:
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.remote("sc://localhost:15001").getOrCreate()
        print("  Spark session created via Spark Connect (localhost)")
    except Exception:
        pass

if spark is None:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    print("  Spark session created via local PySpark")

# ── Step 5: Run pytest ────────────────────────────────────────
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
sys.exit(exit_code)
