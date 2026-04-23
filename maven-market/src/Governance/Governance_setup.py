# Databricks notebook source
# Create audit schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS maven_market_catalog.audit
    COMMENT 'Audit logs, ingestion metadata, and pipeline observability'
""")

# Verify all 4 schemas exist
print("✅ Schemas in maven_market_catalog:")
spark.sql("SHOW SCHEMAS IN maven_market_catalog").show()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS maven_market_catalog.audit.pipeline_logs (
        log_id          STRING    COMMENT 'Unique log entry ID',
        pipeline_name   STRING    COMMENT 'Pipeline or notebook name',
        table_name      STRING    COMMENT 'Target table name',
        status          STRING    COMMENT 'SUCCESS or FAILED',
        rows_processed  LONG      COMMENT 'Records processed',
        rows_dropped    LONG      COMMENT 'Records dropped',
        error_message   STRING    COMMENT 'Error details if failed',
        run_start       TIMESTAMP COMMENT 'Pipeline start time',
        run_end         TIMESTAMP COMMENT 'Pipeline end time',
        environment     STRING    COMMENT 'dev / test / prod',
        logged_at       TIMESTAMP
    )
    COMMENT 'Central audit log for all pipeline runs'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

print("✅ Audit pipeline_logs table created")

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS maven_market_catalog.audit.user_region_mapping (
        user_email   STRING    COMMENT 'Databricks user email',
        region_id    INT       COMMENT 'Region the user can access',
        region_name  STRING    COMMENT 'Region name',
        created_at   TIMESTAMP COMMENT 'When mapping was created'
    )
    COMMENT 'Maps users to their allowed regions for RLS enforcement'
""")

# Insert sample mappings — update with real team emails
spark.sql("""
    INSERT INTO maven_market_catalog.audit.user_region_mapping VALUES
    ('akash@anupamom322gmail.onmicrosoft.com', 1, 'Central US', current_timestamp()),
    ('anupamom322@gmail.com', 2, 'Central US', current_timestamp()),
    ('admin@anupamom322gmail.onmicrosoft.com', 3, 'Central US', current_timestamp()),
    ('samhith@anupamom322gmail.onmicrosoft.com', 4, 'Central US', current_timestamp()),
    ('aliya@anupamom322gmail.onmicrosoft.com', 5, 'Central US', current_timestamp()),
    ('yashika@anupamom322gmail.onmicrosoft.com', 6, 'Central US', current_timestamp())
""")

print("✅ User-region mapping table created and populated")
spark.sql("SELECT * FROM maven_market_catalog.audit.user_region_mapping").show()

# COMMAND ----------

# Data Engineers — Read/Write on all schemas
grants = [
    "GRANT USE CATALOG ON CATALOG maven_market_catalog TO `maven-data-engineers`",
    "GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA maven_market_catalog.bronze TO `maven-data-engineers`",
    "GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA maven_market_catalog.silver TO `maven-data-engineers`",
    "GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA maven_market_catalog.gold TO `maven-data-engineers`",
    "GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA maven_market_catalog.audit TO `maven-data-engineers`"
]

for grant in grants:
    spark.sql(grant)

print("✅ Data Engineers — Full access granted on all schemas")

# COMMAND ----------

# Analysts — Read-only on Gold schema only
analyst_grants = [
    "GRANT USE CATALOG ON CATALOG maven_market_catalog TO `maven-analyst`",
    "GRANT USE SCHEMA, SELECT ON SCHEMA maven_market_catalog.gold TO `maven-analyst`"
]

for grant in analyst_grants:
    spark.sql(grant)

print("✅ Analysts — Read-only access granted on Gold schema")

# COMMAND ----------

# Verify grants
spark.sql("""
    SHOW GRANTS ON SCHEMA maven_market_catalog.gold
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Row Level Security (RLS)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE FUNCTION maven_market_catalog.gold.region_access_filter(
        region_id INT
    )
    RETURNS BOOLEAN
    RETURN
        IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
        OR IS_ACCOUNT_GROUP_MEMBER('admins')
        OR EXISTS (
            SELECT 1
            FROM maven_market_catalog.audit.user_region_mapping
            WHERE user_email = CURRENT_USER()
            AND region_id = region_id
        )
""")

print("✅ RLS filter function created")

# COMMAND ----------

# RLS via SQL View — correct approach for DLT Materialized Views
# Create a secure view on top of the DLT materialized view

spark.sql("""
    CREATE OR REPLACE VIEW maven_market_catalog.gold.vw_store_performance_rls
    AS
    SELECT s.*
    FROM maven_market_catalog.gold.agg_store_performance s
    WHERE
        IS_ACCOUNT_GROUP_MEMBER('admins')
        OR IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
        OR EXISTS (
            SELECT 1
            FROM maven_market_catalog.audit.user_region_mapping m
            WHERE m.user_email = CURRENT_USER()
            AND m.region_id = s.region_id
        )
""")

print("✅ RLS view created: vw_store_performance_rls")
print("   Admins + Data Engineers → see ALL regions")
print("   Analysts → see ONLY their mapped region")

# COMMAND ----------

# Test the view — as admin you should see all 444 rows
count = spark.sql("""
    SELECT COUNT(*) as total_rows
    FROM maven_market_catalog.gold.vw_store_performance_rls
""").collect()[0][0]

print(f"✅ RLS view verification:")
print(f"   Total rows visible to current user: {count}")
print(f"   Current user: {spark.sql('SELECT CURRENT_USER()').collect()[0][0]}")

# Show sample with region info
spark.sql("""
    SELECT region_id, sales_region, store_name, total_revenue
    FROM maven_market_catalog.gold.vw_store_performance_rls
    LIMIT 5
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Column Level Security (CLS)
# MAGIC

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE FUNCTION maven_market_catalog.gold.mask_address(
        address STRING
    )
    RETURNS STRING
    RETURN
        CASE
            WHEN IS_ACCOUNT_GROUP_MEMBER('admins')
              OR IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
            THEN address
            ELSE '*** MASKED ***'
        END
""")

print("✅ Address masking function created")

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE FUNCTION maven_market_catalog.gold.mask_birthdate(
        birthdate DATE
    )
    RETURNS DATE
    RETURN
        CASE
            WHEN IS_ACCOUNT_GROUP_MEMBER('admins')
              OR IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
            THEN birthdate
            ELSE NULL
        END
""")

print("✅ Birthdate masking function created")

# COMMAND ----------

# dim_customer is also a materialized view
# So we create a secure view with masking instead

spark.sql("""
    CREATE OR REPLACE VIEW maven_market_catalog.gold.vw_customer_cls
    AS
    SELECT
        customer_key,
        customer_id,
        customer_acct_num,
        first_name,
        last_name,
        full_name,
        CASE
            WHEN IS_ACCOUNT_GROUP_MEMBER('admins')
              OR IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
            THEN customer_address
            ELSE '*** MASKED ***'
        END AS customer_address,
        customer_city,
        customer_state_province,
        customer_postal_code,
        customer_country,
        CASE
            WHEN IS_ACCOUNT_GROUP_MEMBER('admins')
              OR IS_ACCOUNT_GROUP_MEMBER('maven-data-engineers')
            THEN birthdate
            ELSE NULL
        END AS birthdate,
        gender,
        marital_status,
        yearly_income,
        education,
        occupation,
        homeowner,
        member_card,
        total_children,
        num_children_at_home,
        acct_open_date,
        gold_processed_at
    FROM maven_market_catalog.gold.dim_customer
""")

print("✅ CLS view created: vw_customer_cls")
print("   customer_address → masked for non-data-engineers")
print("   birthdate        → NULL for non-data-engineers")

# COMMAND ----------

# As admin you should see real values
result = spark.sql("""
    SELECT
        customer_id,
        full_name,
        customer_address
    FROM maven_market_catalog.gold.vw_customer_cls
    LIMIT 5
""")

print("✅ CLS verification — values visible to admin:")
result.show(truncate=False)

# COMMAND ----------



# COMMAND ----------


