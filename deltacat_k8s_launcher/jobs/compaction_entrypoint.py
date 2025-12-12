"""
Compaction job entrypoint.

This runs inside the Ray cluster to perform actual DeltaCAT compaction.
"""

import argparse
import ray
import logging
import os
import uuid
from typing import List, Optional, Set
from urllib.parse import urlparse

# Import DeltaCAT compaction components
try:
    from deltacat.compute.compactor_v2.compaction_session import compact_partition
    from deltacat.compute.compactor.model.compact_partition_params import CompactPartitionParams
    from deltacat.types.media import ContentType
    from deltacat.storage import metastore
    from deltacat.storage.model.partition import (
        PartitionLocator,
        Partition,
    )
    from deltacat.storage.model.locator import (
        StreamLocator,
        TableLocator,
        TableVersionLocator,
        NamespaceLocator,
    )
    from deltacat.catalog.model.properties import CatalogProperties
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


def _create_partition_locator_from_path(
    s3_path: str,
    namespace: str = "default",
    table_name: str = "table",
    table_version: str = "v1",
) -> PartitionLocator:
    """
    Create a PartitionLocator from an S3 path.
    
    This creates a minimal partition locator structure for path-based compaction.
    The partition_id is generated to ensure uniqueness.
    
    Args:
        s3_path: S3 path to the partition
        namespace: Namespace name (default: "default")
        table_name: Table name (default: "table")
        table_version: Table version (default: "v1")
    
    Returns:
        PartitionLocator for the path
    """
    bucket, prefix = _parse_s3_path(s3_path)
    
    # Generate a unique partition ID
    partition_id = str(uuid.uuid4())
    
    # Create namespace locator
    namespace_locator = NamespaceLocator.of(namespace=namespace)
    
    # Create table locator
    table_locator = TableLocator.of(
        namespace_locator=namespace_locator,
        table_name=table_name,
    )
    
    # Create table version locator
    table_version_locator = TableVersionLocator.of(
        table_locator=table_locator,
        table_version=table_version,
    )
    
    # Create stream locator
    stream_locator = StreamLocator.of(
        table_version_locator=table_version_locator,
        stream_id=f"s3://{bucket}/{prefix}",
        stream_format="DELTA",
    )
    
    # Create partition locator (unpartitioned)
    partition_locator = PartitionLocator.of(
        stream_locator=stream_locator,
        partition_values=None,  # Unpartitioned
        partition_id=partition_id,
    )
    
    return partition_locator


def _get_catalog_from_s3_path(s3_path: str) -> CatalogProperties:
    """
    Create a minimal CatalogProperties from S3 path.
    
    Args:
        s3_path: S3 path
    
    Returns:
        CatalogProperties configured for S3
    """
    # CatalogProperties uses root path, which can be S3
    # Use the S3 path as the root
    return CatalogProperties(root=s3_path)


def _infer_column_names_from_schema(primary_keys: List[str]) -> List[str]:
    """
    Infer all column names from primary keys.
    
    This is a simplified approach. In production, you would:
    1. Read the schema from the first parquet file
    2. Or get schema from catalog/metastore
    3. Or require schema to be passed as a parameter
    
    Args:
        primary_keys: List of primary key column names
    
    Returns:
        List of all column names (for now, just primary keys)
    """
    # TODO: In production, read actual schema from data files
    # For now, return primary keys as a minimal set
    return primary_keys.copy()


def run_compaction(
    input_path: str,
    output_path: str,
    primary_keys: List[str],
    sort_keys: Optional[List[str]] = None,
    partition_keys: Optional[List[str]] = None,
    namespace: Optional[str] = None,
    table_name: Optional[str] = None,
    table_version: Optional[str] = None,
    records_per_compacted_file: int = 4_000_000,
    hash_bucket_count: int = 1,
    drop_duplicates: bool = True,
):
    """
    Run DeltaCAT compaction.
    
    Args:
        input_path: Input data path (S3 or local)
        output_path: Output data path (S3 or local)
        primary_keys: Primary key columns
        sort_keys: Optional sort key columns
        partition_keys: Optional partition key columns (not used in locator creation)
        namespace: Optional namespace (default: "default")
        table_name: Optional table name (default: "table")
        table_version: Optional table version (default: "v1")
        records_per_compacted_file: Records per output file (default: 4M)
        hash_bucket_count: Hash bucket count (default: 1)
        drop_duplicates: Whether to drop duplicates (default: True)
    """
    logger.info(f"⚡ Starting DeltaCAT Compaction")
    logger.info(f"   Input:  {input_path}")
    logger.info(f"   Output: {output_path}")
    logger.info(f"   Keys:   {primary_keys}")
    
    # Initialize Ray (auto-detects cluster in K8s)
    if not ray.is_initialized():
        ray.init(address="auto")
        logger.info("✅ Ray cluster connected")
    
    if not DELTACAT_AVAILABLE:
        logger.warning("⚠️  DeltaCAT not available - running placeholder")
        import time
        time.sleep(30)
        logger.info("✅ Placeholder compaction complete")
        return
    
    # Set defaults
    namespace = namespace or os.getenv("DELTACAT_NAMESPACE", "default")
    table_name = table_name or os.getenv("DELTACAT_TABLE_NAME", "table")
    table_version = table_version or os.getenv("DELTACAT_TABLE_VERSION", "v1")
    
    try:
        # Create catalog from S3 path
        catalog = _get_catalog_from_s3_path(input_path)
        logger.info(f"✅ Created catalog for S3 bucket")
        
        # Create partition locators
        source_partition_locator = _create_partition_locator_from_path(
            input_path,
            namespace=namespace,
            table_name=f"{table_name}_source",
            table_version=table_version,
        )
        
        dest_partition_locator = _create_partition_locator_from_path(
            output_path,
            namespace=namespace,
            table_name=f"{table_name}_dest",
            table_version=table_version,
        )
        
        logger.info(f"✅ Created partition locators")
        logger.info(f"   Source partition ID: {source_partition_locator.partition_id}")
        logger.info(f"   Dest partition ID: {dest_partition_locator.partition_id}")
        
        # Get or infer column names
        # In production, this should come from schema inspection
        all_column_names = _infer_column_names_from_schema(primary_keys)
        
        # Get the source partition to find the last stream position
        # For path-based compaction, we'll use a high stream position
        # In production, you'd query the actual partition
        try:
            source_partition = metastore.get_partition(
                stream_locator=source_partition_locator.stream_locator,
                partition_values=None,
                catalog=catalog,
            )
            last_stream_position = source_partition.stream_position or 0
            logger.info(f"   Found source partition with stream position: {last_stream_position}")
        except Exception as e:
            logger.warning(f"⚠️  Could not get source partition, using stream position 0: {e}")
            last_stream_position = 0
        
        # Convert sort keys to SortKey objects if provided
        sort_key_objects = None
        if sort_keys:
            from deltacat.storage import SortKey
            sort_key_objects = [
                SortKey.of(column_name=key, descending=False)
                for key in sort_keys
            ]
        
        # Create compaction parameters
        compact_params = CompactPartitionParams.of({
            "catalog": catalog,
            "source_partition_locator": source_partition_locator,
            "destination_partition_locator": dest_partition_locator,
            "primary_keys": set(primary_keys),
            "last_stream_position_to_compact": last_stream_position,
            "compacted_file_content_type": ContentType.PARQUET,
            "records_per_compacted_file": records_per_compacted_file,
            "hash_bucket_count": hash_bucket_count,
            "drop_duplicates": drop_duplicates,
            "sort_keys": sort_key_objects,
            "all_column_names": all_column_names,
            "deltacat_storage": metastore,
            "deltacat_storage_kwargs": {"catalog": catalog},
            "list_deltas_kwargs": {
                "catalog": catalog,
                "equivalent_table_types": [],
            },
        })
        
        logger.info(f"📝 Compaction parameters:")
        logger.info(f"   Records per file: {records_per_compacted_file}")
        logger.info(f"   Hash buckets: {hash_bucket_count}")
        logger.info(f"   Drop duplicates: {drop_duplicates}")
        logger.info(f"   Last stream position: {last_stream_position}")
        
        # Run compaction
        logger.info(f"🔄 Running compaction...")
        compact_partition(params=compact_params)
        
        logger.info("✅ Compaction complete")
        
    except Exception as e:
        logger.error(f"❌ Compaction failed: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DeltaCAT Compaction Entrypoint")
    parser.add_argument("--input", required=True, help="Input data path (S3)")
    parser.add_argument("--output", required=True, help="Output data path (S3)")
    parser.add_argument("--primary-keys", required=True, help="Comma-separated primary keys")
    parser.add_argument("--sort-keys", help="Comma-separated sort keys")
    parser.add_argument("--partition-keys", help="Comma-separated partition keys")
    parser.add_argument("--namespace", help="Namespace (default: default)")
    parser.add_argument("--table-name", help="Table name (default: table)")
    parser.add_argument("--table-version", help="Table version (default: v1)")
    parser.add_argument("--records-per-file", type=int, default=4_000_000, help="Records per compacted file")
    parser.add_argument("--hash-bucket-count", type=int, default=1, help="Hash bucket count")
    parser.add_argument("--drop-duplicates", action="store_true", default=True, help="Drop duplicates")
    parser.add_argument("--no-drop-duplicates", dest="drop_duplicates", action="store_false", help="Don't drop duplicates")
    
    args = parser.parse_args()
    
    primary_keys_list = [k.strip() for k in args.primary_keys.split(",")]
    sort_keys_list = [k.strip() for k in args.sort_keys.split(",")] if args.sort_keys else None
    partition_keys_list = [k.strip() for k in args.partition_keys.split(",")] if args.partition_keys else None
    
    run_compaction(
        input_path=args.input,
        output_path=args.output,
        primary_keys=primary_keys_list,
        sort_keys=sort_keys_list,
        partition_keys=partition_keys_list,
        namespace=args.namespace,
        table_name=args.table_name,
        table_version=args.table_version,
        records_per_compacted_file=args.records_per_file,
        hash_bucket_count=args.hash_bucket_count,
        drop_duplicates=args.drop_duplicates,
    )
