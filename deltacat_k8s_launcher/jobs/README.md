# DeltaCAT Job Entrypoints

This directory contains the job entrypoints that run inside the Ray cluster to perform actual DeltaCAT operations.

## Compaction Entrypoint

`compaction_entrypoint.py` - Performs DeltaCAT compaction operations.

### Usage

```bash
python -m deltacat_k8s_launcher.jobs.compaction_entrypoint \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id,user_id \
  --sort-keys timestamp \
  --records-per-file 4000000 \
  --hash-bucket-count 1
```

### Features

- Creates partition locators from S3 paths
- Sets up catalog configuration automatically
- Supports all compaction parameters
- Handles schema inference (basic implementation)
- Full error handling and logging

### Parameters

- `--input`: Input S3 path (required)
- `--output`: Output S3 path (required)
- `--primary-keys`: Comma-separated primary keys (required)
- `--sort-keys`: Optional comma-separated sort keys
- `--partition-keys`: Optional partition keys (for future use)
- `--namespace`: Namespace (default: "default")
- `--table-name`: Table name (default: "table")
- `--table-version`: Table version (default: "v1")
- `--records-per-file`: Records per compacted file (default: 4M)
- `--hash-bucket-count`: Hash bucket count (default: 1)
- `--drop-duplicates`: Drop duplicates (default: True)
- `--no-drop-duplicates`: Don't drop duplicates

## Conversion Entrypoint

`conversion_entrypoint.py` - Performs DeltaCAT conversion operations (Iceberg).

### Usage

```bash
python -m deltacat_k8s_launcher.jobs.conversion_entrypoint \
  --input s3://bucket/input/ \
  --output s3://bucket/output/ \
  --primary-keys id \
  --table-format iceberg \
  --iceberg-catalog-uri s3://bucket/catalog/ \
  --iceberg-table my_table \
  --iceberg-namespace default \
  --enforce-uniqueness
```

### Features

- Creates Iceberg catalog connections
- Sets up S3 filesystem for Iceberg operations
- Supports primary key uniqueness enforcement
- Configurable parallelism
- Full error handling and logging

### Parameters

- `--input`: Input data path (required)
- `--output`: Output data path (required)
- `--primary-keys`: Comma-separated primary keys (required)
- `--table-format`: Table format (default: "iceberg")
- `--iceberg-catalog-uri`: Iceberg catalog URI
- `--iceberg-table`: Iceberg table name
- `--iceberg-namespace`: Iceberg namespace
- `--warehouse-path`: Warehouse path (defaults to output path)
- `--enforce-uniqueness`: Enforce primary key uniqueness (default: True)
- `--no-enforce-uniqueness`: Don't enforce uniqueness
- `--task-max-parallelism`: Maximum parallel tasks

## Implementation Notes

### Compaction

The compaction entrypoint:
1. Parses S3 paths to extract bucket and prefix
2. Creates partition locators with unique partition IDs
3. Sets up catalog properties from S3 root
4. Infers column names (basic - should be enhanced to read actual schema)
5. Creates compaction parameters with all required fields
6. Calls `compact_partition` with proper parameters

### Conversion

The conversion entrypoint:
1. Creates Iceberg catalog from URI or warehouse path
2. Sets up S3 filesystem for PyArrow
3. Creates converter session parameters
4. Calls `converter_session` to perform conversion

### Future Enhancements

1. **Schema Inference**: Read actual schema from Parquet files instead of inferring from primary keys
2. **Catalog Integration**: Better integration with existing DeltaCAT catalogs
3. **Error Recovery**: Add retry logic and better error handling
4. **Progress Reporting**: Emit progress metrics for monitoring
5. **Validation**: Add pre-flight validation of paths and configurations

