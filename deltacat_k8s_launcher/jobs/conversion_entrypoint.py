"""
Conversion job entrypoint.

This runs inside the Ray cluster to perform DeltaCAT conversion.
"""

import argparse
import ray
import logging
import os
from typing import List, Optional
from urllib.parse import urlparse

# Import DeltaCAT conversion components
try:
    from deltacat.compute.converter.converter_session import converter_session
    from deltacat.compute.converter.model.converter_session_params import ConverterSessionParams
    from pyiceberg.catalog import load_catalog
    from fsspec import AbstractFileSystem
    import pyarrow.fs
    DELTACAT_AVAILABLE = True
except ImportError as e:
    DELTACAT_AVAILABLE = False
    logging.warning(f"DeltaCAT not available - using placeholder: {e}")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def _parse_s3_path(s3_path: str) -> tuple[str, str]:
    """
    Parse S3 path into bucket and prefix.
    
    Args:
        s3_path: S3 path (e.g., s3://bucket/prefix/)
    
    Returns:
        Tuple of (bucket, prefix)
    """
    if not s3_path.startswith("s3://"):
        raise ValueError(f"Invalid S3 path: {s3_path}. Must start with 's3://'")
    
    parsed = urlparse(s3_path)
    bucket = parsed.netloc
    prefix = parsed.path.lstrip("/")
    
    return bucket, prefix


def _create_iceberg_catalog(
    catalog_uri: Optional[str] = None,
    warehouse_path: Optional[str] = None,
) -> any:
    """
    Create an Iceberg catalog instance.
    
    Args:
        catalog_uri: Iceberg catalog URI (e.g., "s3://bucket/catalog/")
        warehouse_path: Warehouse path (S3 bucket or local path)
    
    Returns:
        Iceberg catalog instance
    """
    if catalog_uri:
        # Load catalog from URI
        logger.info(f"Loading Iceberg catalog from URI: {catalog_uri}")
        catalog = load_catalog(
            name="default",
            uri=catalog_uri,
            **{
                "s3.endpoint": os.getenv("S3_ENDPOINT"),
                "warehouse": warehouse_path or catalog_uri,
            }
        )
    else:
        # Create a simple S3-based catalog
        if not warehouse_path:
            raise ValueError("Either catalog_uri or warehouse_path must be provided")
        
        logger.info(f"Creating S3-based Iceberg catalog for warehouse: {warehouse_path}")
        catalog = load_catalog(
            name="default",
            **{
                "type": "rest",
                "uri": warehouse_path,
                "warehouse": warehouse_path,
            }
        )
    
    return catalog


def _create_s3_filesystem(warehouse_path: str) -> AbstractFileSystem:
    """
    Create an S3 filesystem for Iceberg operations.
    
    Args:
        warehouse_path: S3 warehouse path
    
    Returns:
        PyArrow S3 filesystem
    """
    bucket, _ = _parse_s3_path(warehouse_path)
    
    # Create S3 filesystem
    s3_fs = pyarrow.fs.S3FileSystem(
        region=os.getenv("AWS_REGION", "us-east-1"),
        endpoint_override=os.getenv("S3_ENDPOINT"),
    )
    
    return s3_fs


def run_conversion(
    input_path: str,
    output_path: str,
    primary_keys: List[str],
    table_format: str = "iceberg",
    iceberg_catalog_uri: Optional[str] = None,
    iceberg_table_name: Optional[str] = None,
    iceberg_namespace: Optional[str] = None,
    warehouse_path: Optional[str] = None,
    enforce_primary_key_uniqueness: bool = True,
    task_max_parallelism: Optional[int] = None,
):
    """
    Run DeltaCAT conversion.
    
    Args:
        input_path: Input data path (S3 or local)
        output_path: Output data path (S3 or local)
        primary_keys: Primary key columns for deduplication
        table_format: Input table format (iceberg, delta, etc.)
        iceberg_catalog_uri: Iceberg catalog URI (if applicable)
        iceberg_table_name: Iceberg table name (if applicable)
        iceberg_namespace: Iceberg namespace (if applicable)
        warehouse_path: Warehouse path for Iceberg (defaults to output_path)
        enforce_primary_key_uniqueness: Whether to enforce PK uniqueness (default: True)
        task_max_parallelism: Maximum parallel tasks (default: auto)
    """
    logger.info(f"⚡ Starting DeltaCAT Conversion")
    logger.info(f"   Input:  {input_path}")
    logger.info(f"   Output: {output_path}")
    logger.info(f"   Keys:   {primary_keys}")
    logger.info(f"   Format: {table_format}")
    
    # Initialize Ray (auto-detects cluster in K8s)
    if not ray.is_initialized():
        ray.init(address="auto")
        logger.info("✅ Ray cluster connected")
    
    if not DELTACAT_AVAILABLE:
        logger.warning("⚠️  DeltaCAT not available - running placeholder")
        import time
        time.sleep(30)
        logger.info("✅ Placeholder conversion complete")
        return
    
    # Set defaults
    warehouse_path = warehouse_path or output_path
    iceberg_namespace = iceberg_namespace or os.getenv("ICEBERG_NAMESPACE", "default")
    iceberg_table_name = iceberg_table_name or os.getenv("ICEBERG_TABLE_NAME", "table")
    
    try:
        # Create Iceberg catalog
        if table_format == "iceberg":
            catalog = _create_iceberg_catalog(
                catalog_uri=iceberg_catalog_uri,
                warehouse_path=warehouse_path,
            )
            logger.info(f"✅ Created Iceberg catalog")
        else:
            raise ValueError(f"Table format '{table_format}' not yet supported. Only 'iceberg' is supported.")
        
        # Create S3 filesystem
        s3_filesystem = _create_s3_filesystem(warehouse_path)
        logger.info(f"✅ Created S3 filesystem")
        
        # Extract warehouse bucket name from path
        warehouse_bucket, _ = _parse_s3_path(warehouse_path)
        
        # Create converter session parameters
        converter_params = ConverterSessionParams.of({
            "catalog": catalog,
            "iceberg_namespace": iceberg_namespace,
            "iceberg_table_name": iceberg_table_name,
            "iceberg_warehouse_bucket_name": warehouse_bucket,
            "merge_keys": primary_keys,  # Use primary keys as merge keys
            "enforce_primary_key_uniqueness": enforce_primary_key_uniqueness,
            "task_max_parallelism": task_max_parallelism,
            "filesystem": s3_filesystem,
            "s3_prefix_override": None,  # Use default prefix
            "compact_previous_position_delete_files": False,
            "position_delete_for_multiple_data_files": True,
        })
        
        logger.info(f"📝 Converter parameters:")
        logger.info(f"   Namespace: {iceberg_namespace}")
        logger.info(f"   Table: {iceberg_table_name}")
        logger.info(f"   Warehouse: {warehouse_bucket}")
        logger.info(f"   Merge keys: {primary_keys}")
        logger.info(f"   Enforce uniqueness: {enforce_primary_key_uniqueness}")
        if task_max_parallelism:
            logger.info(f"   Max parallelism: {task_max_parallelism}")
        
        # Run conversion
        logger.info(f"🔄 Running conversion...")
        metadata, snapshot_id = converter_session(params=converter_params)
        
        logger.info(f"✅ Conversion complete")
        logger.info(f"   Snapshot ID: {snapshot_id}")
        logger.info(f"   Metadata: {metadata}")
        
    except Exception as e:
        logger.error(f"❌ Conversion failed: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DeltaCAT Conversion Entrypoint")
    parser.add_argument("--input", required=True, help="Input data path")
    parser.add_argument("--output", required=True, help="Output data path")
    parser.add_argument("--primary-keys", required=True, help="Comma-separated primary keys")
    parser.add_argument("--table-format", default="iceberg", help="Input table format")
    parser.add_argument("--iceberg-catalog-uri", help="Iceberg catalog URI")
    parser.add_argument("--iceberg-table", help="Iceberg table name")
    parser.add_argument("--iceberg-namespace", help="Iceberg namespace")
    parser.add_argument("--warehouse-path", help="Warehouse path (defaults to output path)")
    parser.add_argument("--enforce-uniqueness", action="store_true", default=True, help="Enforce primary key uniqueness")
    parser.add_argument("--no-enforce-uniqueness", dest="enforce_uniqueness", action="store_false", help="Don't enforce uniqueness")
    parser.add_argument("--task-max-parallelism", type=int, help="Maximum parallel tasks")
    
    args = parser.parse_args()
    
    primary_keys_list = [k.strip() for k in args.primary_keys.split(",")]
    
    run_conversion(
        input_path=args.input,
        output_path=args.output,
        primary_keys=primary_keys_list,
        table_format=args.table_format,
        iceberg_catalog_uri=args.iceberg_catalog_uri,
        iceberg_table_name=args.iceberg_table,
        iceberg_namespace=args.iceberg_namespace,
        warehouse_path=args.warehouse_path,
        enforce_primary_key_uniqueness=args.enforce_uniqueness,
        task_max_parallelism=args.task_max_parallelism,
    )
