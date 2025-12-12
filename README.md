# TPC-H Databricks Asset Bundle

This is a Databricks Asset Bundle (DAB) project implementing the TPC-H dataset using Spark Declarative Pipelines (formerly Delta Live Tables).

More details on TPC-H can be found on the [TPC website](http://www.tpc.org/tpch/default.asp) and in the [specification document](http://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v2.18.0.pdf).

## Project Structure

```
├── databricks.yml              # Main bundle configuration
├── resources/
│   └── pipelines/
│       └── pipelines.yml       # Pipeline resource definitions
└── src/
    └── tpch/
        ├── silver/             # Silver layer (Python)
        │   └── silver_tables.py
        └── gold/               # Gold layer (SQL)
            ├── dim_customer.sql
            ├── dim_supplier.sql
            ├── dim_part.sql
            ├── dim_part_supplier_xrf.sql
            ├── fct_orders.sql
            ├── fct_orders_items.sql
            ├── rpt_pricing_summary.sql
            └── rpt_minimum_cost_suppliers.sql
```

### Data Layers

- **Silver Layer**: Streaming tables with `AUTO CDC FROM SNAPSHOT` for incremental data capture from source TPC-H tables. Handles data cleaning and standardization.
- **Gold Layer**: Streaming tables using `AUTO CDC INTO` for dimension (`dim_*`) and fact (`fct_*`) tables. Materialized views for reports (`rpt_*`).

## Prerequisites

- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html) installed and configured
- Access to a Databricks workspace with Unity Catalog enabled
- Source TPC-H data available in a catalog/schema

## Configuration

Pipeline parameters are defined in `resources/pipelines/pipelines.yml`:

| Parameter | Description |
|-----------|-------------|
| `src_catalog` | Source catalog containing TPC-H data |
| `src_schema` | Source schema containing TPC-H tables |
| `silver_schema` | Target schema for silver layer tables |
| `gold_schema` | Target schema for gold layer tables |

## Deployment

### Validate the bundle

```bash
databricks bundle validate
```

### Deploy to development

```bash
databricks bundle deploy
```

### Deploy to a specific target

```bash
databricks bundle deploy --target dev
```

### Run the pipeline

```bash
databricks bundle run tpch_pipeline
```

## Development

### Local Setup

1. Install the Databricks CLI:
   ```bash
   pip install databricks-cli
   ```

2. Configure authentication:
   ```bash
   databricks configure
   ```

3. Validate your bundle configuration:
   ```bash
   databricks bundle validate
   ```

## Legacy dbt Project

This project also contains the original dbt models in the `models/` folder for reference:

- `models/base/` - Ephemeral base models wrapping source tables
- `models/ods/` - Operational Data Store (normalized view)
- `models/wh/` - Dimensional Data Warehouse (star schema)

To run the dbt project, add a profile to `~/.dbt/profiles.yml`:

```yaml
tpch:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: CATALOG_NAME
      schema: SCHEMA_NAME
      host: YOURORG.databrickshost.com
      http_path: /SQL/YOUR/HTTP/PATH
      threads: 4
```

Then run:
```bash
dbt deps
dbt run
```
