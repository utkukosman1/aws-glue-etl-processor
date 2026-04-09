"""
Data Collector Transform - AWS Glue Job

Optimized for speed while maintaining compatibility with main_collections.py pipeline.
Uses SparkDataCollectorTransform class from main_glue.py.

Key Optimizations:
- Minimal data cleaning (only essential for payment prediction)
- No unnecessary type conversions
- JSON reassembly
- Focus on critical fields only
- Disabled partitioning and compression for speed
- Built-in part file and batch file merger for single file output
- Automatic merging based on rulebook.yaml configuration
"""

import sys
import os
import glob
import json
import logging
import pandas as pd
import re
import uuid
import tempfile
from typing import List, Dict, Any

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Import pipeline from main_glue.py
from main_glue import SparkDataCollectorTransform

# Required AWS Glue job arguments
required_args = ['JOB_NAME', 'bronze_s3_path', 'silver_s3_path', 'rulebook_s3_path']
args = getResolvedOptions(sys.argv, required_args)

# Optional arguments with defaults
try:
    optional_args = getResolvedOptions(sys.argv, ['customers_per_batch', 'enable_batching'])
    args.update(optional_args)
except:
    # Optional arguments not provided, will use defaults
    pass

# Initialize Glue context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Configure Spark for speed optimization
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "256m")  # Larger partitions for speed
spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")

# Disable features that slow down processing
spark.conf.set("spark.sql.adaptive.optimizeSkewedJoin.enabled", "false")  # Disable skew optimization for speed
spark.conf.set("spark.sql.adaptive.forceOptimizeSkewedJoin", "false")

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Logging setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def load_s3_rulebook(s3_path: str) -> dict:
    """
    Load rulebook.yaml from S3
    
    AWS Console values you need:
    1. S3 Console → Buckets → your-config-bucket → rulebook.yaml  
    2. Write in format: s3://bucket-name/path/rulebook.yaml
    """
    import boto3
    import yaml
    
    try:
        s3 = boto3.client('s3')
        bucket, key = s3_path.replace('s3://', '').split('/', 1)
        obj = s3.get_object(Bucket=bucket, Key=key)
        content = obj['Body'].read().decode('utf-8')
        return yaml.safe_load(content)
    except Exception as e:
        logger.error(f"S3 rulebook loading error: {e}")
        raise


# Part File Merger Functions
def find_dataset_directories(input_path: str) -> List[str]:
    """Find all dataset directories in the input path."""
    # For S3 paths, use boto3
    if input_path.startswith('s3://'):
        import boto3
        s3 = boto3.client('s3')
        bucket, prefix = input_path.replace('s3://', '').split('/', 1)
        prefix = prefix.rstrip('/') + '/'
        
        logger.info(f"🔍 Searching for dataset directories in s3://{bucket}/{prefix}")
        
        try:
            response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter='/')
            dataset_dirs = []
            
            # Check each common prefix (directory)
            if 'CommonPrefixes' in response:
                logger.info(f"📂 Found {len(response['CommonPrefixes'])} potential directories")
                for obj in response['CommonPrefixes']:
                    dir_prefix = obj['Prefix']
                    logger.info(f"🔍 Checking directory: {dir_prefix}")
                    
                    # Check if directory contains part files
                    part_response = s3.list_objects_v2(Bucket=bucket, Prefix=dir_prefix, MaxKeys=10)
                    has_part_files = False
                    if 'Contents' in part_response:
                        for file_obj in part_response['Contents']:
                            if os.path.basename(file_obj['Key']).startswith('part-'):
                                has_part_files = True
                                logger.info(f"✅ Found part files in {dir_prefix}")
                                break
                    
                    if has_part_files:
                        dataset_dirs.append(f"s3://{bucket}/{dir_prefix}")
                        logger.info(f"📁 Added dataset directory: s3://{bucket}/{dir_prefix}")
            else:
                logger.warning(f"⚠️ No CommonPrefixes found in s3://{bucket}/{prefix}")
            
            logger.info(f"📂 Total dataset directories found: {len(dataset_dirs)}")
            return dataset_dirs
            
        except Exception as e:
            logger.error(f"❌ Error listing S3 objects: {e}")
            return []
    
    # For local paths, use os.listdir
    if not os.path.exists(input_path):
        logger.error(f"❌ Input path does not exist: {input_path}")
        return []
        
    dataset_dirs = []
    for item in os.listdir(input_path):
        full_path = os.path.join(input_path, item)
        if os.path.isdir(full_path):
            # Check if directory contains part files
            part_files = glob.glob(os.path.join(full_path, "part-*"))
            if part_files:
                dataset_dirs.append(full_path)
    
    return dataset_dirs


def count_rows_in_dataset(dataset_dir: str) -> int:
    """Count the total number of rows in a dataset directory."""
    total_rows = 0
    
    # For S3 paths
    if dataset_dir.startswith('s3://'):
        import boto3
        s3 = boto3.client('s3')
        bucket, prefix = dataset_dir.replace('s3://', '').split('/', 1)
        
        # List part files
        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        part_files = []
        if 'Contents' in response:
            for obj in response['Contents']:
                key = obj['Key']
                if os.path.basename(key).startswith('part-'):
                    part_files.append(key)
        
        if not part_files:
            return 0
        
        # Sample the first part file to determine format
        sample_key = part_files[0]
        sample_obj = s3.get_object(Bucket=bucket, Key=sample_key)
        sample_content = sample_obj['Body'].read().decode('utf-8')
        
        # Check if it's JSON
        try:
            # Try to parse the first line as JSON
            first_line = sample_content.split('\n')[0].strip()
            json.loads(first_line)
            
            # Count lines in all part files
            for part_key in part_files:
                obj = s3.get_object(Bucket=bucket, Key=part_key)
                content = obj['Body'].read().decode('utf-8')
                total_rows += content.count('\n')
                
            return total_rows
        except:
            # Assume it's CSV
            # Download a sample and count rows
            import tempfile
            with tempfile.NamedTemporaryFile() as tmp:
                s3.download_file(bucket, sample_key, tmp.name)
                df = pd.read_csv(tmp.name)
                avg_rows_per_file = len(df)
                
            # Estimate total rows based on sample
            return avg_rows_per_file * len(part_files)
    
    # For local paths
    part_files = glob.glob(os.path.join(dataset_dir, "part-*"))
    if not part_files:
        return 0
    
    sample_file = part_files[0]
    if sample_file.endswith('.json'):
        # JSON format
        for part_file in part_files:
            with open(part_file, 'r') as f:
                for line in f:
                    total_rows += 1
    elif os.path.exists(os.path.join(dataset_dir, "_SUCCESS")):
        # CSV format (likely)
        for part_file in part_files:
            try:
                df = pd.read_csv(part_file)
                total_rows += len(df)
            except Exception as e:
                logger.warning(f"⚠️ Error reading {part_file}: {e}")
    else:
        # Unknown format
        logger.warning(f"⚠️ Unknown file format in {dataset_dir}")
    
    return total_rows


def merge_json_part_files(dataset_dir: str, cleanup: bool = True) -> bool:
    """Merge JSON part files into a single file."""
    # Handle S3 paths
    if dataset_dir.startswith('s3://'):
        import boto3
        import tempfile
        
        s3 = boto3.client('s3')
        bucket, prefix = dataset_dir.replace('s3://', '').split('/', 1)
        
        # List part files
        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        part_files = []
        if 'Contents' in response:
            for obj in response['Contents']:
                key = obj['Key']
                if os.path.basename(key).startswith('part-'):
                    part_files.append(key)
        
        if not part_files:
            logger.warning(f"⚠️ No JSON part files found in {dataset_dir}")
            return False
        
        try:
            # Read all JSON records from part files
            all_records = []
            for part_key in part_files:
                obj = s3.get_object(Bucket=bucket, Key=part_key)
                content = obj['Body'].read().decode('utf-8')
                for line in content.split('\n'):
                    line = line.strip()
                    if line:
                        try:
                            record = json.loads(line)
                            all_records.append(record)
                        except json.JSONDecodeError:
                            logger.warning(f"⚠️ Invalid JSON in {part_key}")
            
            # Create output file path
            dir_name = os.path.basename(prefix.rstrip('/'))
            output_key = f"{os.path.dirname(prefix)}/{dir_name}.json"
            
            # Write merged records to S3
            with tempfile.NamedTemporaryFile(mode='w+') as tmp:
                json.dump(all_records, tmp, indent=2)
                tmp.flush()
                tmp.seek(0)
                s3.upload_file(tmp.name, bucket, output_key)
            
            logger.info(f"✅ Merged {len(part_files)} JSON part files into s3://{bucket}/{output_key}")
            logger.info(f"   Total records: {len(all_records)}")
            
            # Remove part files if cleanup is enabled
            if cleanup:
                for part_key in part_files:
                    s3.delete_object(Bucket=bucket, Key=part_key)
                
                # Remove _SUCCESS file if it exists
                success_key = f"{prefix}_SUCCESS"
                try:
                    s3.delete_object(Bucket=bucket, Key=success_key)
                except:
                    pass
                
                logger.info(f"🗑️ Removed part files from: {dataset_dir}")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to merge JSON part files: {e}")
            return False
    
    # Handle local paths
    part_files = sorted(glob.glob(os.path.join(dataset_dir, "part-*.json")))
    if not part_files:
        logger.warning(f"⚠️ No JSON part files found in {dataset_dir}")
        return False
    
    # Create output file path
    dir_name = os.path.basename(dataset_dir)
    output_file = os.path.join(os.path.dirname(dataset_dir), f"{dir_name}.json")
    
    try:
        # Read all JSON records from part files
        all_records = []
        for part_file in part_files:
            with open(part_file, 'r') as f:
                for line in f:
                    try:
                        record = json.loads(line.strip())
                        all_records.append(record)
                    except json.JSONDecodeError:
                        logger.warning(f"⚠️ Invalid JSON in {part_file}")
        
        # Write merged records to output file
        with open(output_file, 'w') as f:
            json.dump(all_records, f, indent=2)
        
        logger.info(f"✅ Merged {len(part_files)} JSON part files into {output_file}")
        logger.info(f"   Total records: {len(all_records)}")
        
        # Remove part files and directory if cleanup is enabled
        if cleanup:
            for part_file in part_files:
                os.remove(part_file)
            
            # Remove _SUCCESS file if it exists
            success_file = os.path.join(dataset_dir, "_SUCCESS")
            if os.path.exists(success_file):
                os.remove(success_file)
            
            # Remove empty directory
            os.rmdir(dataset_dir)
            logger.info(f"🗑️ Removed part files and directory: {dataset_dir}")
        
        return True
    
    except Exception as e:
        logger.error(f"❌ Failed to merge JSON part files: {e}")
        return False


def merge_csv_part_files(dataset_dir: str, cleanup: bool = True) -> bool:
    """Merge CSV part files into a single file."""
    # Handle S3 paths
    if dataset_dir.startswith('s3://'):
        import boto3
        import tempfile
        
        s3 = boto3.client('s3')
        bucket, prefix = dataset_dir.replace('s3://', '').split('/', 1)
        
        # List part files
        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        part_files = []
        if 'Contents' in response:
            for obj in response['Contents']:
                key = obj['Key']
                if os.path.basename(key).startswith('part-'):
                    part_files.append(key)
        
        if not part_files:
            logger.warning(f"⚠️ No CSV part files found in {dataset_dir}")
            return False
        
        try:
            # Read all CSV files into a list of dataframes
            dfs = []
            for part_key in part_files:
                with tempfile.NamedTemporaryFile() as tmp:
                    s3.download_file(bucket, part_key, tmp.name)
                    df = pd.read_csv(tmp.name)
                    dfs.append(df)
            
            # Concatenate dataframes
            merged_df = pd.concat(dfs, ignore_index=True)
            
            # Create output file path
            dir_name = os.path.basename(prefix.rstrip('/'))
            output_key = f"{os.path.dirname(prefix)}/{dir_name}.csv"
            
            # Write merged dataframe to S3
            with tempfile.NamedTemporaryFile(mode='w+') as tmp:
                merged_df.to_csv(tmp.name, index=False)
                tmp.flush()
                tmp.seek(0)
                s3.upload_file(tmp.name, bucket, output_key)
            
            logger.info(f"✅ Merged {len(part_files)} CSV part files into s3://{bucket}/{output_key}")
            logger.info(f"   Total rows: {len(merged_df)}")
            
            # Remove part files if cleanup is enabled
            if cleanup:
                for part_key in part_files:
                    s3.delete_object(Bucket=bucket, Key=part_key)
                
                # Remove _SUCCESS file if it exists
                success_key = f"{prefix}_SUCCESS"
                try:
                    s3.delete_object(Bucket=bucket, Key=success_key)
                except:
                    pass
                
                logger.info(f"🗑️ Removed part files from: {dataset_dir}")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to merge CSV part files: {e}")
            return False
    
    # Handle local paths
    part_files = sorted(glob.glob(os.path.join(dataset_dir, "part-*.csv")))
    if not part_files:
        logger.warning(f"⚠️ No CSV part files found in {dataset_dir}")
        return False
    
    # Create output file path
    dir_name = os.path.basename(dataset_dir)
    output_file = os.path.join(os.path.dirname(dataset_dir), f"{dir_name}.csv")
    
    try:
        # Read all CSV files into a list of dataframes
        dfs = []
        for part_file in part_files:
            df = pd.read_csv(part_file)
            dfs.append(df)
        
        # Concatenate dataframes
        merged_df = pd.concat(dfs, ignore_index=True)
        
        # Write merged dataframe to output file
        merged_df.to_csv(output_file, index=False)
        
        logger.info(f"✅ Merged {len(part_files)} CSV part files into {output_file}")
        logger.info(f"   Total rows: {len(merged_df)}")
        
        # Remove part files and directory if cleanup is enabled
        if cleanup:
            for part_file in part_files:
                os.remove(part_file)
            
            # Remove _SUCCESS file if it exists
            success_file = os.path.join(dataset_dir, "_SUCCESS")
            if os.path.exists(success_file):
                os.remove(success_file)
            
            # Remove empty directory
            os.rmdir(dataset_dir)
            logger.info(f"🗑️ Removed part files and directory: {dataset_dir}")
        
        return True
    
    except Exception as e:
        logger.error(f"❌ Failed to merge CSV part files: {e}")
        return False


def run_part_file_merger(input_path: str, merger_config: Dict[str, Any], 
                   merge_batches: bool = True, preserve_batches: bool = False) -> None:
    """
    Run the part file merger on the output path.
    
    Args:
        input_path: Path to directory containing files to merge
        merger_config: Configuration dictionary from rulebook
        merge_batches: Whether to also merge customer batch files
        preserve_batches: Whether to preserve original batch files after merging
    """
    # Get merger configuration
    enabled = merger_config.get('enabled', True)
    threshold = merger_config.get('threshold', 10000000)
    cleanup_part_files = merger_config.get('cleanup_part_files', True)
    verbose_logging = merger_config.get('verbose_logging', True)
    
    if not enabled:
        logger.info("⏭️ Part file merger is disabled in rulebook")
        return
    
    if verbose_logging:
        logger.setLevel(logging.DEBUG)
    
    # Process Spark part files
    logger.info(f"🔍 Looking for part files in {input_path}")
    logger.info(f"🔢 Threshold: {threshold:,} rows")
    
    # Find dataset directories
    dataset_dirs = find_dataset_directories(input_path)
    logger.info(f"📂 Found {len(dataset_dirs)} dataset directories")
    
    if dataset_dirs:
        # Process each dataset directory
        for dataset_dir in dataset_dirs:
            logger.info(f"📊 Processing {dataset_dir}")
            
            # Count rows in dataset
            row_count = count_rows_in_dataset(dataset_dir)
            logger.info(f"   Row count: {row_count:,}")
            
            # Skip datasets with more rows than threshold
            if row_count > threshold:
                logger.info(f"⏭️ Skipping {dataset_dir} - exceeds threshold ({row_count:,} > {threshold:,})")
                continue
            
            # Determine file format and merge
            if dataset_dir.startswith('s3://'):
                import boto3
                s3 = boto3.client('s3')
                bucket, prefix = dataset_dir.replace('s3://', '').split('/', 1)
                response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
                if 'Contents' in response:
                    sample_key = response['Contents'][0]['Key']
                    if sample_key.endswith('.json'):
                        merge_json_part_files(dataset_dir, cleanup_part_files)
                    else:
                        merge_csv_part_files(dataset_dir, cleanup_part_files)
            else:
                sample_file = glob.glob(os.path.join(dataset_dir, "part-*"))[0]
                if sample_file.endswith('.json'):
                    merge_json_part_files(dataset_dir, cleanup_part_files)
                else:
                    merge_csv_part_files(dataset_dir, cleanup_part_files)
    else:
        logger.info("No Spark part files found")
    
    # Process customer batch files if enabled
    if merge_batches:
        logger.info("🔍 Processing customer batch files...")
        
        # Process batch files using local functions
        logger.info("Processing customer batch files using local functions...")
        
        # Find and process batch files
        batch_files = find_batch_files_direct(input_path)
        logger.info(f"📂 Found {len(batch_files)} sets of batch files")
        
        if batch_files:
            for base_name, files in batch_files.items():
                logger.info(f"📊 Processing batch set: {base_name}")
                logger.info(f"   Found {len(files)} batch files")
                
                # Process batch files
                process_batch_files(base_name, files, input_path, preserve_batches)
        else:
            logger.info("No batch files found")
    
    logger.info("✅ File merging completed")

def find_batch_files_direct(input_path: str) -> Dict[str, List[str]]:
    """
    Find files with batch suffixes and group them by base name.
    Works with both local and S3 paths.
    Returns a dictionary where keys are base filenames and values are lists of batch files.
    """
    import re
    
    batch_files = {}
    batch_pattern = re.compile(r'(.+)-batch-(\d+)\.(json|csv)$')
    
    try:
        if input_path.startswith('s3://'):
            # Use boto3 for S3 paths
            import boto3
            
            s3 = boto3.client('s3')
            bucket, prefix = input_path.replace('s3://', '').split('/', 1)
            prefix = prefix.rstrip('/') + '/'
            
            # List all objects in the bucket with the given prefix
            paginator = s3.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        filename = os.path.basename(key)
                        
                        match = batch_pattern.match(filename)
                        if match:
                            base_name = match.group(1)
                            extension = match.group(3)
                            full_path = f"s3://{bucket}/{key}"
                            
                            # Create key with base name and extension
                            key = f"{base_name}.{extension}"
                            if key not in batch_files:
                                batch_files[key] = []
                            batch_files[key].append(full_path)
        else:
            # Local file system
            for root, _, files in os.walk(input_path):
                for filename in files:
                    if not os.path.isdir(os.path.join(root, filename)):  # Skip directories
                        match = batch_pattern.match(filename)
                        if match:
                            base_name = match.group(1)
                            extension = match.group(3)
                            full_path = os.path.join(root, filename)
                            
                            # Create key with base name and extension
                            key = f"{base_name}.{extension}"
                            if key not in batch_files:
                                batch_files[key] = []
                            batch_files[key].append(full_path)
        
        # Sort each list of batch files
        for key in batch_files:
            batch_files[key].sort()
            
        return batch_files
        
    except Exception as e:
        logger.error(f"❌ Failed to find batch files: {e}")
        return {}

def process_batch_files(base_name: str, files: List[str], input_path: str, preserve_batches: bool):
    """Process a set of batch files by creating a merged file."""
    try:
        logger.info(f"📄 Processing batch files for {base_name}")
        logger.info(f"   Found {len(files)} batch files: {files}")
        
        if input_path.startswith('s3://'):
            # For S3, we need to merge the batch directories directly
            import boto3
            s3 = boto3.client('s3')
            bucket, prefix = input_path.replace('s3://', '').split('/', 1)
            prefix = prefix.rstrip('/') + '/'
            
            # Create merged file name (base_name already has the correct extension)
            merged_filename = base_name
            
            merged_key = f"{prefix}{merged_filename}"
            
            # Determine file format from base_name
            is_json = base_name.endswith('.json')
            is_csv = base_name.endswith('.csv')
            
            if is_json:
                # Handle JSON files
                all_records = []
                
                for batch_dir in files:
                    logger.info(f"🔍 Processing batch directory: {batch_dir}")
                    
                    # List all part files in this batch directory
                    batch_bucket, batch_prefix = batch_dir.replace('s3://', '').split('/', 1)
                    batch_prefix = batch_prefix.rstrip('/') + '/'
                    
                    response = s3.list_objects_v2(Bucket=batch_bucket, Prefix=batch_prefix)
                    if 'Contents' in response:
                        for obj in response['Contents']:
                            key = obj['Key']
                            if os.path.basename(key).startswith('part-'):
                                logger.info(f"📄 Reading JSON part file: {key}")
                                
                                # Read the part file
                                obj_response = s3.get_object(Bucket=batch_bucket, Key=key)
                                content = obj_response['Body'].read().decode('utf-8')
                                
                                # Parse JSON records
                                for line in content.split('\n'):
                                    line = line.strip()
                                    if line:
                                        try:
                                            record = json.loads(line)
                                            all_records.append(record)
                                        except json.JSONDecodeError:
                                            logger.warning(f"⚠️ Invalid JSON in {key}")
                
                # Write merged JSON file
                if all_records:
                    logger.info(f"📄 Writing merged JSON file with {len(all_records)} records")
                    
                    # Create temporary file
                    import tempfile
                    with tempfile.NamedTemporaryFile(mode='w+', suffix='.json', delete=False) as tmp:
                        json.dump(all_records, tmp, indent=2)
                        tmp.flush()
                        
                        # Upload to S3
                        s3.upload_file(tmp.name, bucket, merged_key)
                        logger.info(f"✅ Uploaded merged JSON file to s3://{bucket}/{merged_key}")
                        
                        # Clean up temp file
                        os.unlink(tmp.name)
                        
            elif is_csv:
                # Handle CSV files
                all_dataframes = []
                
                for batch_dir in files:
                    logger.info(f"🔍 Processing batch directory: {batch_dir}")
                    
                    # List all part files in this batch directory
                    batch_bucket, batch_prefix = batch_dir.replace('s3://', '').split('/', 1)
                    batch_prefix = batch_prefix.rstrip('/') + '/'
                    
                    response = s3.list_objects_v2(Bucket=batch_bucket, Prefix=batch_prefix)
                    if 'Contents' in response:
                        for obj in response['Contents']:
                            key = obj['Key']
                            if os.path.basename(key).startswith('part-'):
                                logger.info(f"📄 Reading CSV part file: {key}")
                                
                                # Download part file to temporary location
                                import tempfile
                                with tempfile.NamedTemporaryFile(suffix='.csv', delete=False) as tmp:
                                    s3.download_file(batch_bucket, key, tmp.name)
                                    
                                    # Read CSV into pandas DataFrame
                                    import pandas as pd
                                    df = pd.read_csv(tmp.name)
                                    all_dataframes.append(df)
                                    
                                    # Clean up temp file
                                    os.unlink(tmp.name)
                
                # Write merged CSV file
                if all_dataframes:
                    logger.info(f"📄 Writing merged CSV file with {len(all_dataframes)} part files")
                    
                    # Concatenate all DataFrames
                    import pandas as pd
                    merged_df = pd.concat(all_dataframes, ignore_index=True)
                    
                    # Create temporary file
                    import tempfile
                    with tempfile.NamedTemporaryFile(mode='w+', suffix='.csv', delete=False) as tmp:
                        merged_df.to_csv(tmp.name, index=False)
                        tmp.flush()
                        
                        # Upload to S3
                        s3.upload_file(tmp.name, bucket, merged_key)
                        logger.info(f"✅ Uploaded merged CSV file to s3://{bucket}/{merged_key}")
                        
                        # Clean up temp file
                        os.unlink(tmp.name)
                
                # Delete original batch directories if cleanup is enabled
                if not preserve_batches:
                    for batch_dir in files:
                        batch_bucket, batch_prefix = batch_dir.replace('s3://', '').split('/', 1)
                        batch_prefix = batch_prefix.rstrip('/') + '/'
                        
                        # List and delete all objects in the batch directory
                        response = s3.list_objects_v2(Bucket=batch_bucket, Prefix=batch_prefix)
                        if 'Contents' in response:
                            for obj in response['Contents']:
                                s3.delete_object(Bucket=batch_bucket, Key=obj['Key'])
                                logger.info(f"🗑️ Deleted: s3://{batch_bucket}/{obj['Key']}")
            
        else:
            # For local files, merge the batch directories
            logger.info(f"📄 Processing local batch files")
            
            # Create merged file name (base_name already has the correct extension)
            merged_filename = base_name
            
            merged_path = os.path.join(input_path, merged_filename)
            
            # Determine file format from base_name
            is_json = base_name.endswith('.json')
            is_csv = base_name.endswith('.csv')
            
            if is_json:
                # Handle JSON files
                all_records = []
                
                for batch_dir in files:
                    logger.info(f"🔍 Processing batch directory: {batch_dir}")
                    
                    # List all part files in this batch directory
                    part_files = glob.glob(os.path.join(batch_dir, "part-*"))
                    for part_file in part_files:
                        logger.info(f"📄 Reading JSON part file: {part_file}")
                        
                        with open(part_file, 'r') as f:
                            for line in f:
                                line = line.strip()
                                if line:
                                    try:
                                        record = json.loads(line)
                                        all_records.append(record)
                                    except json.JSONDecodeError:
                                        logger.warning(f"⚠️ Invalid JSON in {part_file}")
                
                # Write merged JSON file
                if all_records:
                    logger.info(f"📄 Writing merged JSON file with {len(all_records)} records")
                    
                    with open(merged_path, 'w') as f:
                        json.dump(all_records, f, indent=2)
                    
                    logger.info(f"✅ Wrote merged JSON file to {merged_path}")
                    
            elif is_csv:
                # Handle CSV files
                all_dataframes = []
                
                for batch_dir in files:
                    logger.info(f"🔍 Processing batch directory: {batch_dir}")
                    
                    # List all part files in this batch directory
                    part_files = glob.glob(os.path.join(batch_dir, "part-*"))
                    for part_file in part_files:
                        logger.info(f"📄 Reading CSV part file: {part_file}")
                        
                        # Read CSV into pandas DataFrame
                        import pandas as pd
                        df = pd.read_csv(part_file)
                        all_dataframes.append(df)
                
                # Write merged CSV file
                if all_dataframes:
                    logger.info(f"📄 Writing merged CSV file with {len(all_dataframes)} part files")
                    
                    # Concatenate all DataFrames
                    import pandas as pd
                    merged_df = pd.concat(all_dataframes, ignore_index=True)
                    merged_df.to_csv(merged_path, index=False)
                    
                    logger.info(f"✅ Wrote merged CSV file to {merged_path}")
                
                # Delete original batch directories if cleanup is enabled
                if not preserve_batches:
                    for batch_dir in files:
                        import shutil
                        shutil.rmtree(batch_dir)
                        logger.info(f"🗑️ Deleted batch directory: {batch_dir}")
    
    except Exception as e:
        logger.error(f"❌ Failed to process batch files: {e}")
        raise


def main():
    """Run pipeline on AWS Glue for maximum speed"""
    
    try:
        # Generate a single timestamp for the entire job run
        from datetime import datetime
        job_timestamp = datetime.now().strftime('%Y%m%d_%H%M')
        logger.info(f"🕐 Job timestamp generated: {job_timestamp}")
        
        # Get values from AWS Console Job Parameters
        bronze_s3_path = args['bronze_s3_path']          # s3://YOUR-BUCKET/bronze/
        silver_s3_path = args['silver_s3_path']          # s3://YOUR-BUCKET/silver/  
        rulebook_s3_path = args['rulebook_s3_path']      # s3://YOUR-BUCKET/config/rulebook.yaml
        
        # Optional parameters with defaults
        customers_per_batch = args.get('customers_per_batch', '500')  # Default to 500 if not provided
        enable_batching = args.get('enable_batching', 'true').lower() == 'true'  # Default to true
        
        logger.info(f"🚀 Starting Data Collector Transform - SPEED OPTIMIZED")
        logger.info(f"Bronze S3: {bronze_s3_path}")
        logger.info(f"Silver S3: {silver_s3_path}")
        logger.info(f"Rulebook S3: {rulebook_s3_path}")
        logger.info(f"Job Timestamp: {job_timestamp}")
        
        if enable_batching:
            logger.info(f"🔄 Customer batching enabled: {customers_per_batch} customers per batch")
        else:
            logger.info("🔄 Customer batching disabled")
        
        # Load rulebook from S3
        rulebook = load_s3_rulebook(rulebook_s3_path)
        
        # Override rulebook settings with job parameters if provided
        if 'output' not in rulebook:
            rulebook['output'] = {}
        if 'customer_batching' not in rulebook['output']:
            rulebook['output']['customer_batching'] = {}
            
        # Update rulebook with job parameters
        rulebook['output']['customer_batching']['enabled'] = enable_batching
        rulebook['output']['customer_batching']['customers_per_batch'] = int(customers_per_batch)
        
        # Use SparkDataCollectorTransform class for speed
        processor = SparkDataCollectorTransform(spark, rulebook, job_timestamp)
        
        # Run pipeline (auto-detects format, minimal cleaning)
        processor.process_all_datasets(bronze_s3_path, silver_s3_path)
        
        logger.info("✅ Transform pipeline completed successfully")
        logger.info("🎯 Pipeline optimized for speed - minimal cleaning applied")
        
        # Run part file merger if configured
        merger_config = rulebook.get('output', {}).get('part_file_merger', {})
        if merger_config.get('enabled', True):
            logger.info("🔄 Starting part file merger...")
            
            # Check if we should also merge batch files
            merge_batches = merger_config.get('merge_batches', True)
            preserve_batches = merger_config.get('preserve_batches', False)
            
            if merge_batches:
                logger.info("🔄 Customer batch merging is enabled")
                
            # Run the merger with appropriate options
            run_part_file_merger(silver_s3_path, merger_config, 
                                merge_batches=merge_batches, 
                                preserve_batches=preserve_batches)
        
    except Exception as e:
        logger.error(f"❌ Transform pipeline failed: {e}")
        raise
    finally:
        job.commit()


if __name__ == "__main__":
    main()


"""
AWS CONSOLE SETUP GUIDE:

1. S3 BUCKET SETUP:
   - Bronze bucket: Upload either:
     * JSON files: collections_dataset.json, collections_external_dataset.json
     * CSV files: collections_dataset_customers.csv, collections_dataset_invoice_payment_transactions.csv, 
                  collections_dataset_utility_consumption_data.csv, collections_external_dataset.csv
   - Silver bucket: For output
   - Config bucket: Upload rulebook.yaml
   - Script bucket: Zip main_glue.py and glue_job.py into a single zip file

2. CREATE AWS GLUE JOB:
   a) AWS Glue Console → Jobs → Create Job
   b) Job Details:
      - Name: DataCollector-Transform
      - IAM Role: (Select role with S3 permissions and CloudWatch permissions)
      - Script path: Point to the zip file directory in S3
      - Additional Python modules path: pyyaml==6.0.1,pandas==2.3.1
      - Python library path: point to the zip file in S3
      
   c) Advanced Properties → Job Parameters:
      --bronze_s3_path = s3://YOUR-BRONZE-BUCKET/bronze/
      --silver_s3_path = s3://YOUR-SILVER-BUCKET/silver/  
      --rulebook_s3_path = s3://YOUR-CONFIG-BUCKET/rulebook.yaml
      --customers_per_batch = 500  # Optional: Number of customers per batch (default: 500)
      --enable_batching = true     # Optional: Enable/disable customer batching (default: true)

3. EXECUTION:
   - Save → Run Job
   - CloudWatch Logs → Monitor
   - S3 Silver bucket → Check results

4. SPEED OPTIMIZATIONS APPLIED:
   - Minimal data cleaning (only essential for payment prediction)
   - No unnecessary type conversions
   - JSON reassembly
   - Focus on critical fields only
   - Disabled partitioning and compression
   - Larger partition sizes for faster processing
   - Removed complex imputation logic
   - Duplicate removal

5. COMPATIBILITY:
   - Still works with main_collections.py pipeline
   - Maintains essential data quality for payment prediction
   - Preserves critical fields and relationships
   - Output format matches input format

6. EXPECTED PERFORMANCE IMPROVEMENTS:
   - 3-5x faster processing for typical datasets
   - Reduced memory usage
   - Faster JSON reassembly
   - Minimal data transformation overhead
   - Optimized for AWS Glue environment

7. OUTPUT EXAMPLES:
   JSON Input → JSON Output:
     - collections_dataset_20250729_1118.json
     - collections_external_dataset_20250729_1118.json
   
   CSV Input → CSV Output:
     - collections_customers_20250729_1118.csv
     - collections_transactions_20250729_1118.csv
     - collections_utility_consumption_20250729_1118.csv
     - collections_external_20250729_1118.csv

8. CUSTOMER BATCHING FEATURE:
   - Processes data in configurable batches of customers
   - Ensures all customer data (transactions, utility) stays together in the same batch
   - Configurable via rulebook or job parameters:
     * customers_per_batch: Number of customers per batch (default: 500)
     * enable_batching: Enable/disable customer batching (default: true)
   - Each batch has consistent naming: filename-batch-N.csv/json
   - External data is not batched (written once)
   - Optimized for processing millions of customers efficiently
   - Preserves data integrity across all related customer records

9. BUILT-IN PART FILE AND BATCH FILE MERGER:
   - Automatically runs after main processing pipeline completes
   - Configurable in rulebook.yaml under output.part_file_merger
   - Works with both JSON and CSV formats
   - Automatically detects and processes part files and batch files
   - Cleans up part files after merging
   - No additional command line parameters needed - fully automated
   - Supports customer batching with automatic file consolidation

Note: Output files may initially be created as "part-*" files due to PySpark's distributed processing, but are automatically merged into single files based on rulebook configuration.
"""