# dbt TPC-H Sample

This is a dbt sample project for Databricks using the `TPC-H` example dataset that ships as a shared database with Databricks.

More details can be found on the [TPC website](http://www.tpc.org/tpch/default.asp) and in the [specification document](http://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v2.18.0.pdf).

The project is laid out as follows:

- `_schema` contains schema defintions and tests in one `.yml` file per model
- `_source` contains source definitions
- `base` contains `ephemeral` base models that serve as wrappers around source models to define column names and data types where necessary
- `ods` represents an Operational Data Store (ODS), i.e. a mostly normalized view of the data. These models may contain more columns than we may choose to publish to the dimensional data warehouse, but don't contain any reporting models.
- `wh` represents the Dimensional Data Warehouse (WH). These models use a star schema methodology made up of fact (`fct_*`) and dimension (`dim_*`) tables. In addition, this schema contains report models (`rpt_*`) that combine fact and dimension tables for business reporting.



## Profile
- Add a new profile to `~/.dbt/profiles.yml` called `tpch`.

```
tpch:
    target: dev
        outputs:
            dev:
            type: databricks
            catalog: CATALOG_NAME #optional catalog name if you are using Unity Catalog]
            schema: SCHEMA_NAME # Required
            host: YOURORG.databrickshost.com # Required
            http_path: /SQL/YOUR/HTTP/PATH # Required
            auth_type: login # Required Personal Access Token (PAT) if using token-based authentication
            threads: 1_OR_MORE
```

## Packages

This project make use of the [dbt_utils](https://github.com/fishtown-analytics/dbt-utils) package, so you will need to call `dbt deps` before running any model to ensure dbt can combile all package macros.




TPCH dataset source database is defined in `_source/source_tpch.yml` . 


```

