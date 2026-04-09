#!/usr/bin/env python3
"""
Standalone script to run the part file merger on an output directory.
This version is designed for local testing *without* AWS Glue dependencies.
Enhanced to support batch-suffixed files from customer batching functionality.

Usage:
    python run_merger_local.py --input_path /path/to/output/dir [options]

Options:
    --input_path PATH       Path to directory containing files to merge (required)
    --threshold NUM         Row threshold for merging (default: 10000000)
    --verbose               Enable verbose logging
    --merge_batches         Merge batch files into single files (for customer batching)
    --preserve_batches      Don't delete batch files after merging them

Examples:
    # Merge only Spark part files
    python run_merger_local.py --input_path ./csv_test_output/
    
    # Merge both Spark part files and customer batch files
    python run_merger_local.py --input_path ./csv_test_output/ --merge_batches
    
    # Merge customer batch files but keep the originals
    python run_merger_local.py --input_path ./csv_test_output/ --merge_batches --preserve_batches
"""

import os
import glob
import json
import logging
import argparse
import pandas as pd
import re
from typing import List, Dict

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def find_dataset_directories(input_path: str) -> list:
    """Finds directories that contain Spark part files."""
    dataset_dirs = []
    for root, dirs, files in os.walk(input_path):
        # Check if this directory contains 'part-' files and a '_SUCCESS' file
        if any(f.startswith('part-') for f in files) and '_SUCCESS' in files:
            dataset_dirs.append(root)
    return dataset_dirs

def find_batch_files(input_path: str) -> Dict[str, List[str]]:
    """
    Find files with batch suffixes and group them by base name.
    Returns a dictionary where keys are base filenames and values are lists of batch files.
    """
    batch_files = {}
    batch_pattern = re.compile(r'(.+)-batch-(\d+)\.(json|csv)$')
    
    # Walk through all files in the directory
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

def get_file_row_count(file_path: str, file_format: str) -> int:
    """Estimate row count for a file."""
    count = 0
    try:
        if file_format == 'json':
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip().startswith('{'): # Count JSON objects
                        count += 1
        elif file_format == 'csv':
            with open(file_path, 'r', encoding='utf-8') as f:
                for i, line in enumerate(f):
                    if i == 0: # Skip header
                        continue
                    count += 1
    except Exception as e:
        logger.warning(f"Could not estimate row count for {file_path}: {e}")
    return count

def count_rows_in_dataset(dataset_dir: str) -> int:
    """Count the total number of rows in a dataset directory."""
    total_rows = 0
    
    # Check file extension to determine format
    part_files = glob.glob(os.path.join(dataset_dir, "part-*"))
    if not part_files:
        return 0
    
    sample_file = part_files[0]
    if sample_file.endswith('.json'):
        # JSON format
        for part_file in part_files:
            total_rows += get_file_row_count(part_file, 'json')
    else:
        # Assume CSV format
        for part_file in part_files:
            total_rows += get_file_row_count(part_file, 'csv')
    
    return total_rows

def merge_json_part_files(dataset_dir: str, cleanup: bool = True) -> bool:
    """Merge JSON part files into a single file."""
    part_files = sorted(glob.glob(os.path.join(dataset_dir, "part-*")))
    if not part_files:
        logger.warning(f"⚠️ No JSON part files found in {dataset_dir}")
        return False
    
    # Create output file path - ensure it's a file, not a directory
    dir_name = os.path.basename(dataset_dir)
    # Remove the .json extension if it exists to avoid conflicts
    if dir_name.endswith('.json'):
        base_name = dir_name[:-5]  # Remove .json extension
    else:
        base_name = dir_name
    
    # Add a suffix to avoid conflicts with existing directories
    output_file = os.path.join(os.path.dirname(dataset_dir), f"{base_name}_merged.json")
    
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
    part_files = sorted(glob.glob(os.path.join(dataset_dir, "part-*")))
    if not part_files:
        logger.warning(f"⚠️ No CSV part files found in {dataset_dir}")
        return False
    
    # Create output file path - ensure it's a file, not a directory
    dir_name = os.path.basename(dataset_dir)
    # Remove the .csv extension if it exists to avoid conflicts
    if dir_name.endswith('.csv'):
        base_name = dir_name[:-4]  # Remove .csv extension
    else:
        base_name = dir_name
    
    # Add a suffix to avoid conflicts with existing directories
    output_file = os.path.join(os.path.dirname(dataset_dir), f"{base_name}_merged.csv")
    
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

def merge_batch_json_files(batch_files: List[str], output_file: str, cleanup: bool = True) -> bool:
    """Merge multiple JSON batch files into a single file."""
    if not batch_files:
        logger.warning(f"⚠️ No JSON batch files provided")
        return False
    
    try:
        # Read all JSON records from batch files
        all_records = []
        for batch_file in batch_files:
            try:
                with open(batch_file, 'r') as f:
                    batch_data = json.load(f)
                    if isinstance(batch_data, list):
                        all_records.extend(batch_data)
                    else:
                        all_records.append(batch_data)
                logger.info(f"✅ Read {len(batch_data) if isinstance(batch_data, list) else 1} records from {batch_file}")
            except json.JSONDecodeError:
                # Try line-by-line JSON parsing (for JSON Lines format)
                with open(batch_file, 'r') as f:
                    for line in f:
                        try:
                            record = json.loads(line.strip())
                            all_records.append(record)
                        except json.JSONDecodeError:
                            logger.warning(f"⚠️ Invalid JSON in {batch_file}")
        
        # Write merged records to output file
        with open(output_file, 'w') as f:
            json.dump(all_records, f, indent=2)
        
        logger.info(f"✅ Merged {len(batch_files)} JSON batch files into {output_file}")
        logger.info(f"   Total records: {len(all_records)}")
        
        # Remove batch files if cleanup is enabled
        if cleanup:
            for batch_file in batch_files:
                os.remove(batch_file)
                logger.info(f"🗑️ Removed batch file: {batch_file}")
        
        return True
        
    except Exception as e:
        logger.error(f"❌ Failed to merge JSON batch files: {e}")
        return False

def merge_batch_csv_files(batch_files: List[str], output_file: str, cleanup: bool = True) -> bool:
    """Merge multiple CSV batch files into a single file."""
    if not batch_files:
        logger.warning(f"⚠️ No CSV batch files provided")
        return False
    
    try:
        # Read all CSV files into a list of dataframes
        dfs = []
        for batch_file in batch_files:
            df = pd.read_csv(batch_file)
            dfs.append(df)
            logger.info(f"✅ Read {len(df)} rows from {batch_file}")
        
        # Concatenate dataframes
        merged_df = pd.concat(dfs, ignore_index=True)
        
        # Write merged dataframe to output file
        merged_df.to_csv(output_file, index=False)
        
        logger.info(f"✅ Merged {len(batch_files)} CSV batch files into {output_file}")
        logger.info(f"   Total rows: {len(merged_df)}")
        
        # Remove batch files if cleanup is enabled
        if cleanup:
            for batch_file in batch_files:
                os.remove(batch_file)
                logger.info(f"🗑️ Removed batch file: {batch_file}")
        
        return True
        
    except Exception as e:
        logger.error(f"❌ Failed to merge CSV batch files: {e}")
        return False

def main():
    parser = argparse.ArgumentParser(description="Run part file merger on an output directory")
    parser.add_argument("--input_path", required=True, help="Path to directory containing part files")
    parser.add_argument("--threshold", type=int, default=10000000, help="Row threshold for merging")
    parser.add_argument("--verbose", action="store_true", help="Enable verbose logging")
    parser.add_argument("--merge_batches", action="store_true", help="Merge batch files into single files")
    parser.add_argument("--preserve_batches", action="store_true", help="Don't clean up batch files after merging")
    args = parser.parse_args()
    
    if args.verbose:
        logger.setLevel(logging.DEBUG)
    
    logger.info(f"🔍 Looking for files in {args.input_path}")
    logger.info(f"🔢 Threshold: {args.threshold:,} rows")
    
    # Process part files (from Spark distributed output)
    logger.info("🔍 Processing Spark part files...")
    dataset_dirs = find_dataset_directories(args.input_path)
    logger.info(f"📂 Found {len(dataset_dirs)} dataset directories with part files")
    
    if dataset_dirs:
        # Process each dataset directory
        for dataset_dir in dataset_dirs:
            logger.info(f"📊 Processing {dataset_dir}")
            
            # Count rows in dataset
            row_count = count_rows_in_dataset(dataset_dir)
            logger.info(f"   Row count: {row_count:,}")
            
            # Skip datasets with more rows than threshold
            if row_count > args.threshold:
                logger.info(f"⏭️ Skipping {dataset_dir} - exceeds threshold ({row_count:,} > {args.threshold:,})")
                continue
            
            # Determine file format and merge
            sample_file = glob.glob(os.path.join(dataset_dir, "part-*"))[0]
            if sample_file.endswith('.json'):
                logger.info(f"📄 Merging JSON files in {dataset_dir}")
                merge_json_part_files(dataset_dir, cleanup=True)
            else:
                logger.info(f"📄 Merging CSV files in {dataset_dir}")
                merge_csv_part_files(dataset_dir, cleanup=True)
    else:
        logger.info("No Spark part files found")
    
    # Process batch files (from customer batching functionality)
    if args.merge_batches:
        logger.info("🔍 Processing customer batch files...")
        batch_files = find_batch_files(args.input_path)
        logger.info(f"📂 Found {len(batch_files)} sets of batch files")
        
        if batch_files:
            for base_name, files in batch_files.items():
                logger.info(f"📊 Processing batch set: {base_name}")
                logger.info(f"   Found {len(files)} batch files")
                
                # Determine file format
                if base_name.endswith('.json'):
                    output_file = os.path.join(args.input_path, f"{base_name[:-5]}_merged.json")
                    logger.info(f"📄 Merging JSON batch files to {output_file}")
                    merge_batch_json_files(files, output_file, cleanup=not args.preserve_batches)
                else:
                    output_file = os.path.join(args.input_path, f"{base_name[:-4]}_merged.csv")
                    logger.info(f"📄 Merging CSV batch files to {output_file}")
                    merge_batch_csv_files(files, output_file, cleanup=not args.preserve_batches)
        else:
            logger.info("No batch files found")
    
    logger.info("✅ File merging completed")

if __name__ == "__main__":
    main()
