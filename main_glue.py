"""
Data Collector Transform - Glue Compatible Version
Optimized for speed while maintaining compatibility with main_collections.py pipeline.
Removes unnecessary cleaning steps and optimizes critical operations.
"""

import argparse
import logging
import sys
import yaml
import os
import glob
from datetime import datetime
from typing import Dict, Any, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, when, trim, lower,
    collect_list, struct, array, lit, coalesce, first, count, sum as spark_sum, 
    max as spark_max, min as spark_min, size
)
from pyspark.sql.types import StructType
import pyspark.sql.functions as F

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class SparkDataCollectorTransform:
    """
    PySpark implementation optimized for speed.
    Focuses only on essential cleaning steps for payment prediction.
    """

    def __init__(self, spark: SparkSession, rulebook_source: Any, job_timestamp: str = None):
        """Initialize with Spark session and rulebook configuration."""
        self.spark = spark
        if isinstance(rulebook_source, dict):
            self.rulebook = rulebook_source
            logger.info("✅ Loaded rulebook from provided dict")
        else:
            self.rulebook = self._load_rulebook(str(rulebook_source))
        
        # Store the job timestamp for consistent file naming
        self.job_timestamp = job_timestamp
        if self.job_timestamp:
            logger.info(f"🕐 Using job timestamp: {self.job_timestamp}")
        
        # Validate rulebook structure
        self._validate_rulebook()
        
        self.cleaning_stats = {}
        self.input_format = None
        self.processed_datasets = {}

    def _load_rulebook(self, rulebook_path: str) -> Dict[str, Any]:
        """Load and validate rulebook configuration."""
        try:
            if rulebook_path.startswith("s3://"):
                import boto3
                s3 = boto3.client('s3')
                bucket, key = rulebook_path.replace('s3://', '').split('/', 1)
                content = s3.get_object(Bucket=bucket, Key=key)['Body'].read().decode('utf-8')
                rulebook = yaml.safe_load(content)
            else:
                with open(rulebook_path, 'r', encoding='utf-8') as f:
                    rulebook = yaml.safe_load(f)
            logger.info(f"✅ Loaded rulebook from: {rulebook_path}")
            return rulebook
        except Exception as e:
            logger.error(f"❌ Failed to load rulebook: {e}")
            raise

    def _validate_rulebook(self):
        """Validate rulebook structure and provide safe defaults for missing sections."""
        logger.info("🔍 Validating rulebook structure...")
        
        # Ensure required sections exist with safe defaults
        if 'cleaning_rules' not in self.rulebook:
            logger.warning("⚠️ Missing 'cleaning_rules' section, using defaults")
            self.rulebook['cleaning_rules'] = {}
        
        if 'file_format_detection' not in self.rulebook:
            logger.warning("⚠️ Missing 'file_format_detection' section, using defaults")
            self.rulebook['file_format_detection'] = {}
        
        if 'output_naming' not in self.rulebook:
            logger.warning("⚠️ Missing 'output_naming' section, using defaults")
            self.rulebook['output_naming'] = {}
        
        if 'output' not in self.rulebook:
            logger.warning("⚠️ Missing 'output' section, using defaults")
            self.rulebook['output'] = {}
        
        logger.info("✅ Rulebook validation completed")

    def detect_input_format(self, bronze_path: str) -> str:
        """Auto-detect input format (JSON or CSV) using rulebook configuration."""
        logger.info(f"🔍 Detecting input format in: {bronze_path}")
        
        # Get file format detection configuration from rulebook
        format_config = self.rulebook.get('file_format_detection', {})
        priority = format_config.get('priority', 'json_first')
        
        try:
            # Check for JSON files first (priority)
            json_patterns = [
                f"{bronze_path}/{format_config.get('json_patterns', {}).get('main_dataset', 'collections_dataset*.json')}",
                f"{bronze_path}/{format_config.get('json_patterns', {}).get('external_dataset', 'collections_external_dataset*.json')}"
            ]
            
            json_files = []
            for pattern in json_patterns:
                if bronze_path.startswith("s3://"):
                    import boto3
                    s3 = boto3.client('s3')
                    bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                    prefix = prefix.rstrip('/') + '/'
                    
                    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                    if 'Contents' in response:
                        for obj in response['Contents']:
                            key = obj['Key']
                            if ('collections_dataset' in key or 'collections_external_dataset' in key) and key.endswith('.json'):
                                json_files.append(f"s3://{bucket}/{key}")
                else:
                    json_files.extend(glob.glob(pattern))
            
            if json_files:
                self.input_format = 'json'
                logger.info("✅ Detected JSON input format")
                return 'json'
            
            # Check for CSV files using rulebook configuration
            csv_patterns = [
                f"{bronze_path}/{format_config.get('csv_patterns', {}).get('customers', '*customers*.csv')}",
                f"{bronze_path}/{format_config.get('csv_patterns', {}).get('transactions', '*transactions*.csv')}",
                f"{bronze_path}/{format_config.get('csv_patterns', {}).get('utility', '*utility*.csv')}",
                f"{bronze_path}/{format_config.get('csv_patterns', {}).get('external', '*external*.csv')}"
            ]
            
            csv_files = []
            for pattern in csv_patterns:
                if bronze_path.startswith("s3://"):
                    import boto3
                    s3 = boto3.client('s3')
                    bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                    prefix = prefix.rstrip('/') + '/'
                    
                    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                    if 'Contents' in response:
                        for obj in response['Contents']:
                            key = obj['Key']
                            if key.endswith('.csv') and any(term in key for term in ['customers', 'transactions']):
                                csv_files.append(f"s3://{bucket}/{key}")
                else:
                    csv_files.extend(glob.glob(pattern))
            
            if csv_files:
                self.input_format = 'csv'
                logger.info("✅ Detected CSV input format")
                return 'csv'
            
            raise ValueError(f"No valid input files found in {bronze_path}")
                
        except Exception as e:
            logger.error(f"❌ Error detecting input format: {e}")
            raise

    def load_bronze_data(self, bronze_path: str) -> Dict[str, DataFrame]:
        """Load bronze data based on detected format."""
        if self.input_format is None:
            self.detect_input_format(bronze_path)
        
        logger.info(f"Loading {self.input_format.upper()} data from bronze: {bronze_path}")
        
        if self.input_format == 'json':
            return self._load_json_data(bronze_path)
        elif self.input_format == 'csv':
            return self._load_csv_data(bronze_path)
        else:
            raise ValueError(f"Unsupported input format: {self.input_format}")

    def _load_json_data(self, bronze_path: str) -> Dict[str, DataFrame]:
        """Load JSON data with nested structure handling."""
        try:
            # Load main collections dataset
            json_glob = f"{bronze_path}/collections_dataset*.json"
            
            if not bronze_path.startswith("s3://"):
                actual_files = glob.glob(json_glob)
                if not actual_files:
                    raise FileNotFoundError(f"No files found matching pattern: {json_glob}")
                collections_file = actual_files[0]
                logger.info(f"Loading collections from: {collections_file}")
                raw_df = self.spark.read.option("multiLine", "true").json(collections_file)
            else:
                raw_df = self.spark.read.option("multiLine", "true").json(json_glob)
            
            logger.info(f"Raw JSON columns: {raw_df.columns}")
            
            # Check for corrupt records
            if "_corrupt_record" in raw_df.columns and len(raw_df.columns) == 1:
                raise ValueError("JSON file could not be parsed correctly")
            
            datasets = {}
            
            # Main collections data (drop nested columns)
            nested_cols = ["invoice_payment_transactions", "utility_consumption_data"]
            collections_df = raw_df
            for col_name in nested_cols:
                if col_name in collections_df.columns:
                    collections_df = collections_df.drop(col_name)
            datasets['collections'] = collections_df
            
            # Extract transactions from nested array
            if "invoice_payment_transactions" in raw_df.columns:
                logger.info(f"Found invoice_payment_transactions column, extracting...")
                
                # Check the structure of the nested array
                sample_raw = raw_df.select("customer_id", "invoice_payment_transactions").limit(3)
                sample_rows = sample_raw.take(3)
                for i, row in enumerate(sample_rows):
                    customer_id = row['customer_id']
                    transactions = row['invoice_payment_transactions']
                    logger.info(f"Sample customer {i+1}: {customer_id} has {len(transactions) if transactions else 0} transactions")
                
                transactions_df = raw_df.select(
                    col("customer_id").alias("parent_customer_id"),
                    F.explode("invoice_payment_transactions").alias("transaction")
                ).select("parent_customer_id", "transaction.*")
                
                # OPTIMIZATION: Cache count once and reuse
                transactions_count = transactions_df.count()
                
                # Ensure customer_id is preserved
                if "customer_id" not in transactions_df.columns:
                    transactions_df = transactions_df.withColumn("customer_id", col("parent_customer_id"))
                    logger.info("Added customer_id column from parent")
                else:
                    logger.info("customer_id column already exists in transactions")
                
                transactions_df = transactions_df.drop("parent_customer_id")
                
                datasets['transactions'] = transactions_df
            else:
                datasets['transactions'] = self.spark.createDataFrame([], StructType([]))
            
            # Extract utility data from nested array
            if "utility_consumption_data" in raw_df.columns:
                logger.info(f"Found utility_consumption_data column, extracting...")
                
                # Check the structure of the nested array
                sample_raw = raw_df.select("customer_id", "utility_consumption_data").limit(3)
                sample_rows = sample_raw.take(3)
                for i, row in enumerate(sample_rows):
                    customer_id = row['customer_id']
                    utility_data = row['utility_consumption_data']
                    logger.info(f"Sample customer {i+1}: {customer_id} has {len(utility_data) if utility_data else 0} utility records")
                
                utility_df = raw_df.select(
                    col("customer_id").alias("parent_customer_id"),
                    F.explode("utility_consumption_data").alias("utility")
                ).select("parent_customer_id", "utility.*")
                
                # OPTIMIZATION: Cache count once and reuse
                utility_count = utility_df.count()
                
                if "customer_id" not in utility_df.columns:
                    utility_df = utility_df.withColumn("customer_id", col("parent_customer_id"))
                    logger.info("Added customer_id column from parent")
                else:
                    logger.info("customer_id column already exists in utility")
                
                utility_df = utility_df.drop("parent_customer_id")
                
                datasets['utility'] = utility_df
            else:
                datasets['utility'] = self.spark.createDataFrame([], StructType([]))
            
            # Load external dataset
            external_glob = f"{bronze_path}/collections_external_dataset*.json"
            try:
                if not bronze_path.startswith("s3://"):
                    external_files = glob.glob(external_glob)
                    if external_files:
                        external_df = self.spark.read.option("multiLine", "true").json(external_files[0])
                    else:
                        external_df = self.spark.createDataFrame([], StructType([]))
                else:
                    external_df = self.spark.read.option("multiLine", "true").json(external_glob)
                datasets['external'] = external_df
            except Exception as e:
                logger.warning(f"Could not load external dataset: {e}")
                datasets['external'] = self.spark.createDataFrame([], StructType([]))
            
            logger.info(f"✅ Loaded JSON data: {len(datasets)} datasets")
            return datasets
            
        except Exception as e:
            logger.error(f"❌ Failed to load JSON data: {e}")
            raise

    def _load_csv_data(self, bronze_path: str) -> Dict[str, DataFrame]:
        """Load CSV data from separate files."""
        try:
            datasets = {}
            
            csv_patterns = {
                'collections': f"{bronze_path}/*customers*.csv",
                'transactions': f"{bronze_path}/*transactions*.csv",
                'utility': f"{bronze_path}/*utility*.csv",
                'external': f"{bronze_path}/*external*.csv"
            }
            
            for dataset_type, pattern in csv_patterns.items():
                try:
                    if bronze_path.startswith("s3://"):
                        import boto3
                        s3 = boto3.client('s3')
                        bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                        prefix = prefix.rstrip('/') + '/'
                        
                        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                        csv_files = []
                        if 'Contents' in response:
                            for obj in response['Contents']:
                                key = obj['Key']
                                if key.endswith('.csv'):
                                    if dataset_type == 'collections' and 'customers' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                                    elif dataset_type == 'transactions' and 'transactions' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                                    elif dataset_type == 'utility' and 'utility' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                                    elif dataset_type == 'external' and 'external' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                        
                        if csv_files:
                            df = self.spark.read.option("header", "true").csv(csv_files[0])
                            datasets[dataset_type] = df
                        else:
                            datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
                    else:
                        csv_files = glob.glob(pattern)
                        if csv_files:
                            df = self.spark.read.option("header", "true").csv(csv_files[0])
                            datasets[dataset_type] = df
                        else:
                            datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
                            
                except Exception as e:
                    logger.warning(f"Failed to load {dataset_type} CSV: {e}")
                    datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
            
            logger.info(f"✅ Loaded CSV data: {len(datasets)} datasets")
            return datasets
            
        except Exception as e:
            logger.error(f"❌ Failed to load CSV data: {e}")
            raise

    def detect_data_type(self, df: DataFrame) -> str:
        """Detect data type based on column content and file patterns."""
        columns = df.columns
        
        # More intelligent detection based on actual columns (adapted from data_cleaner.py)
        if 'invoice_id' in columns:
            # Transaction data - has invoice_id, payment behavior fields
            return 'transactions'
        elif 'meter_id' in columns or 'consumption_value' in columns:
            # Utility data - has meter_id or consumption_value
            return 'utility'
        elif 'temperature_celsius' in columns or 'economic_index' in columns:
            # External data - has weather/economic indicators
            return 'external'
        elif 'customer_id' in columns:
            # Collections/Customer data - has customer_id but no invoice_id
            return 'collections'
        
        # Fallback to rulebook-based detection
        datasets_config = self.rulebook.get('datasets', {})
        for dataset_type, config in datasets_config.items():
            indicators = config.get('data_type_indicators', [])
            if any(indicator in columns for indicator in indicators):
                return dataset_type
        
        # If still unknown, try to infer from column patterns
        if 'customer_id' in columns:
            if 'invoice' in str(columns).lower() or 'payment' in str(columns).lower():
                return 'transactions'
            elif 'utility' in str(columns).lower() or 'consumption' in str(columns).lower():
                return 'utility'
            else:
                return 'collections'
        
        logger.warning(f"Could not determine data type for columns: {columns}")
        return "unknown"

    def get_dataset_metrics(self, df: DataFrame, stage: str) -> Dict[str, Any]:
        """Metrics calculation."""
        try:
            row_count = df.count()
            column_count = len(df.columns)
            
            # Quick null count check for critical columns only
            critical_columns = ['customer_id', 'invoice_id', 'payment_date', 'due_date']
            existing_critical = [col for col in critical_columns if col in df.columns]
            
            if existing_critical:
                null_expressions = [F.sum(F.when(col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in existing_critical]
                null_counts_result = df.select(null_expressions).collect()[0]
                null_counts = {c: null_counts_result[f"null_{c}"] for c in existing_critical}
            else:
                null_counts = {}
            
            return {
                "stage": stage,
                "row_count": row_count,
                "column_count": column_count,
                "critical_column_nulls": null_counts
            }
        except Exception as e:
            logger.error(f"Error calculating metrics: {e}")
            return {"stage": stage, "error": str(e)}

    def clean_data(self, df: DataFrame, dataset_type: str) -> DataFrame:
        """
        Data cleaning focused on essential operations for payment prediction.
        Removes unnecessary steps that slow down processing.
        """
        data_type = self.detect_data_type(df)
        logger.info(f"Cleaning {data_type} data (pipeline)...")
        
        # OPTIMIZATION: Cache DataFrame count once and reuse
        df_count = df.count()
        logger.info(f"DataFrame count: {df_count}")
        
        # OPTIMIZATION: Cache DataFrame for expensive operations
        df = df.cache()
        
        initial_metrics = self.get_dataset_metrics(df, "initial")
        
        # 1. Essential cleaning only - remove duplicates on critical fields
        logger.info("Step 1: Removing duplicates...")
        df = self._remove_duplicates_simple(df, data_type)
        
        # 2. Drop only columns with 100% missing values (critical for payment prediction)
        logger.info("Step 2: Processing column removal...")
        df = self._drop_fully_missing_columns(df, data_type)
        
        # 3. Clean only critical string fields
        logger.info("Step 3: Cleaning critical strings...")
        df = self._clean_critical_strings(df, data_type)
        
        # 4. Convert only essential date fields
        logger.info("Step 4: Converting essential dates...")
        df = self._convert_essential_dates(df, data_type)
        
        # 5. Minimal imputation for critical fields only
        logger.info("Step 5: Applying minimal imputation...")
        df = self._minimal_imputation(df, data_type)
        
        # 6. Drop rows with missing essential IDs
        logger.info("Step 6: Dropping missing essential IDs...")
        df = self._drop_missing_essential_ids(df, data_type)
        
        final_metrics = self.get_dataset_metrics(df, "final")
        self.cleaning_stats[dataset_type] = {
            "data_type": data_type,
            "initial_metrics": initial_metrics,
            "final_metrics": final_metrics,
            "rows_removed": initial_metrics.get("row_count", 0) - final_metrics.get("row_count", 0),
            "columns_removed": initial_metrics.get("column_count", 0) - final_metrics.get("column_count", 0)
        }
        
        logger.info(f"{data_type.title()} data cleaning completed.")
        
        # OPTIMIZATION: Unpersist cached DataFrame to free memory
        df.unpersist()
        
        # Performance summary
        final_count = df.count()
        logger.info(f"Performance Summary: Processed {df_count} -> {final_count} rows, preserved {len(df.columns)} columns")
        
        return df

    def _remove_duplicates_simple(self, df: DataFrame, data_type: str) -> DataFrame:
        """Remove duplicates using rulebook-based deduplication rules."""
        # OPTIMIZATION: Cache initial count once
        initial_count = df.count()
        
        # Get deduplication rules from rulebook
        dedup_config = self.rulebook.get('cleaning_rules', {}).get('deduplication', {})
        if not dedup_config.get('enabled', True):
            logger.info(f"Deduplication disabled for {data_type}")
            return df
        
        dedup_rules = dedup_config.get('rules', {}).get(data_type, {})
        if not dedup_rules:
            logger.info(f"No deduplication rules found for {data_type}, removing exact duplicates")
            df = df.dropDuplicates()
        else:
            # Use primary key from rulebook
            primary_key = dedup_rules.get('primary', [])
            if primary_key and all(col in df.columns for col in primary_key):
                df = df.dropDuplicates(primary_key)
                logger.info(f"{data_type.title()}: Removed duplicates using primary key: {primary_key}")
            else:
                # Fallback to alternative key
                fallback_key = dedup_rules.get('fallback', [])
                if fallback_key and all(col in df.columns for col in fallback_key):
                    df = df.dropDuplicates(fallback_key)
                    logger.info(f"{data_type.title()}: Removed duplicates using fallback key: {fallback_key}")
                else:
                    # Last resort: remove exact duplicates
                    df = df.dropDuplicates()
                    logger.info(f"{data_type.title()}: No valid deduplication keys found, removed exact duplicates")
        
        # OPTIMIZATION: Cache final count once
        final_count = df.count()
        if final_count < initial_count:
            logger.info(f"Removed {initial_count - final_count} duplicate rows from {data_type}")
        else:
            logger.info(f"No duplicates found in {data_type} data")
        
        return df

    def _drop_fully_missing_columns(self, df: DataFrame, data_type: str = None) -> DataFrame:
        """Drop only columns with 100% missing values using rulebook configuration."""
        # Get column removal configuration from rulebook with safe defaults
        try:
            cleaning_rules = self.rulebook.get('cleaning_rules', {})
            column_removal_config = cleaning_rules.get('column_removal', {})
            threshold_config = cleaning_rules.get('column_threshold_drop', {})
        except Exception as e:
            logger.warning(f"Error accessing rulebook configuration: {e}, using defaults")
            column_removal_config = {}
            threshold_config = {}
        
        # Cache total rows count - only count once
        total_rows = df.count()
        if total_rows == 0:
            return df
        
        # 1. Apply pattern-based column removal from rulebook
        if column_removal_config.get('enabled', True):
            remove_patterns = column_removal_config.get('remove_patterns', {})
            # Use passed data_type or detect if not provided
            if data_type is None:
                data_type = self.detect_data_type(df)
            if data_type is None:
                data_type = "unknown"
            data_type_patterns = remove_patterns.get(data_type, [])
            
            if data_type_patterns:
                logger.info(f"Applying pattern-based column removal for {data_type}: {data_type_patterns}")
                # Note: This is a implementation - could be enhanced with regex matching
                for pattern in data_type_patterns:
                    if pattern in df.columns:
                        df = df.drop(pattern)
                        logger.info(f"Dropped column matching pattern: {pattern}")
        
        # 2. Apply threshold-based column removal - OPTIMIZED: Single scan for all columns
        if threshold_config.get('enabled', True):
            threshold_percent = threshold_config.get('threshold_percent', 100)
            exclude_patterns = threshold_config.get('exclude_patterns', [])
            
            # Only drop columns with 100% missing values (as per rulebook)
            if threshold_percent == 100:
                # OPTIMIZATION: Calculate null counts for all columns in a single scan
                null_count_expressions = []
                for col_name in df.columns:
                    # Skip excluded columns
                    if any(exclude_pattern in col_name for exclude_pattern in exclude_patterns):
                        continue
                    null_count_expressions.append(
                        F.sum(F.when(col(col_name).isNull(), 1).otherwise(0)).alias(f"null_{col_name}")
                    )
                
                if null_count_expressions:
                    # Single scan to get all null counts
                    null_counts_result = df.select(null_count_expressions).collect()[0]
                    
                    # Find columns to drop
                    columns_to_drop = []
                    for col_name in df.columns:
                        if any(exclude_pattern in col_name for exclude_pattern in exclude_patterns):
                            continue
                        
                        null_count = null_counts_result[f"null_{col_name}"]
                        if null_count == total_rows:
                            columns_to_drop.append(col_name)
                    
                    if columns_to_drop:
                        df = df.drop(*columns_to_drop)
                        logger.info(f"Dropped {len(columns_to_drop)} fully missing columns: {columns_to_drop}")
        
        logger.info(f"Preserved {len(df.columns)} columns after column removal")
        return df

    def _clean_critical_strings(self, df: DataFrame, data_type: str) -> DataFrame:
        """Clean only critical string fields for payment prediction using rulebook configuration."""
        # Get string cleaning configuration from rulebook with safe defaults
        try:
            cleaning_rules = self.rulebook.get('cleaning_rules', {})
            string_config = cleaning_rules.get('string_cleaning', {})
        except Exception as e:
            logger.warning(f"Error accessing string cleaning configuration: {e}, using defaults")
            string_config = {}
        
        if not string_config.get('enabled', True):
            logger.info("String cleaning disabled in rulebook")
            return df
        
        # Get critical fields from rulebook
        critical_fields = string_config.get('critical_fields', [
            'customer_id', 'customer_type', 'payment_channel', 'utility_type', 'payment_method',
            'notification_channel', 'city', 'district', 'contact_preference',
            'income_bracket', 'gender'
        ])
        
        # Find existing critical fields in the DataFrame
        existing_critical = [field for field in critical_fields if field in df.columns]
        
        if existing_critical:
            logger.info(f"Cleaning critical string fields: {existing_critical}")
            
            # Apply string cleaning operations based on rulebook
            operations = string_config.get('operations', ['trim_whitespace', 'to_lowercase'])
            
            # OPTIMIZATION: Apply all operations in single pass for each field
            for field in existing_critical:
                field_expr = col(field)
                
                # Apply operations in sequence
                if 'trim_whitespace' in operations:
                    field_expr = trim(field_expr)
                if 'to_lowercase' in operations:
                    field_expr = lower(field_expr)
                
                # Single withColumn call per field
                df = df.withColumn(field, field_expr)
                    
            logger.info(f"Applied string cleaning operations: {operations}")
        else:
            logger.info("No critical string fields found for cleaning")
        
        return df

    def _convert_essential_dates(self, df: DataFrame, data_type: str) -> DataFrame:
        """Convert only essential date fields for payment prediction using rulebook configuration."""
        try:
            # Get datetime conversion configuration from rulebook with safe defaults
            cleaning_rules = self.rulebook.get('cleaning_rules', {})
            datetime_config = cleaning_rules.get('datetime_conversion', {})
            
            if not datetime_config.get('enabled', True):
                logger.info("DateTime conversion disabled in rulebook")
                return df
            
            # Get critical date fields from rulebook with safe defaults
            critical_date_fields = datetime_config.get('critical_date_fields', [
                'payment_date', 'due_date', 'invoice_date', 'reading_date'
            ])
            
            # Ensure critical_date_fields is a list
            if not isinstance(critical_date_fields, list):
                logger.warning(f"critical_date_fields is not a list: {type(critical_date_fields)}, using defaults")
                critical_date_fields = ['payment_date', 'due_date', 'invoice_date', 'reading_date']
            
            # Get excluded columns from rulebook (important for preserving fields like reminder_dates)
            exclude_columns = datetime_config.get('exclude_columns')
            
            # Ensure exclude_columns is a list (handle None case)
            if exclude_columns is None or not isinstance(exclude_columns, list):
                logger.warning(f"exclude_columns is not a list: {type(exclude_columns)}, using defaults")
                exclude_columns = ['reminder_dates', 'partial_payment_history']
            
            # Find existing critical date fields that are not excluded
            existing_dates = []
            for field in critical_date_fields:
                if field in df.columns and field not in exclude_columns:
                    existing_dates.append(field)
            
            if existing_dates:
                logger.info(f"Converting critical date fields: {existing_dates}")
                logger.info(f"Excluded from conversion: {[col for col in exclude_columns if col in df.columns]}")
                
                for field in existing_dates:
                    try:
                        # Convert to timestamp format to match original data_collector output
                        # Handle different date formats and ensure output is "yyyy-MM-dd HH:mm:ss"
                        df = df.withColumn(field, 
                            when(col(field).isNotNull(),
                                coalesce(
                                    # Try parsing as "yyyy-MM-dd" and format to timestamp
                                    F.date_format(F.to_timestamp(col(field), "yyyy-MM-dd"), "yyyy-MM-dd HH:mm:ss"),
                                    # Try parsing as "MM/dd/yyyy" and format to timestamp
                                    F.date_format(F.to_timestamp(col(field), "MM/dd/yyyy"), "yyyy-MM-dd HH:mm:ss"),
                                    # Try parsing as "yyyy-MM-dd HH:mm:ss" (already in correct format)
                                    F.date_format(F.to_timestamp(col(field), "yyyy-MM-dd HH:mm:ss"), "yyyy-MM-dd HH:mm:ss"),
                                    # Try parsing as "yyyy-MM-dd'T'HH:mm:ss" (ISO format)
                                    F.date_format(F.to_timestamp(col(field), "yyyy-MM-dd'T'HH:mm:ss"), "yyyy-MM-dd HH:mm:ss"),
                                    # Try parsing as "yyyy-MM-dd'T'HH:mm:ss.SSS" (ISO with milliseconds)
                                    F.date_format(F.to_timestamp(col(field), "yyyy-MM-dd'T'HH:mm:ss.SSS"), "yyyy-MM-dd HH:mm:ss"),
                                    # Fallback: try to parse as timestamp and format
                                    F.date_format(F.to_timestamp(col(field)), "yyyy-MM-dd HH:mm:ss"),
                                    # Last resort: keep original value
                                    col(field)
                                ))
                            .otherwise(col(field)))
                    except Exception as e:
                        logger.warning(f"Could not convert {field} to timestamp: {e}")
                        # If conversion fails, try to add time component to date-only strings
                        try:
                            df = df.withColumn(field, 
                                when(col(field).isNotNull() & col(field).rlike("^\\d{4}-\\d{2}-\\d{2}$"),
                                    F.concat(col(field), F.lit(" 00:00:00"))
                                ).otherwise(col(field)))
                        except Exception as e2:
                            logger.warning(f"Could not add time component to {field}: {e2}")
            else:
                logger.info("No critical date fields found for conversion")
                
        except Exception as e:
            logger.error(f"Error in _convert_essential_dates: {e}")
            logger.info("Continuing with original DataFrame")
        
        return df

    def _minimal_imputation(self, df: DataFrame, data_type: str) -> DataFrame:
        """Minimal imputation for critical fields only using rulebook configuration."""
        # Get imputation configuration from rulebook with safe defaults
        cleaning_rules = self.rulebook.get('cleaning_rules', {})
        imputation_config = cleaning_rules.get('imputation', {})
        
        if not imputation_config.get('enabled', True):
            logger.info("Imputation disabled in rulebook")
            return df
        
        # Get never-impute fields from rulebook (critical for preserving payment behavior)
        never_impute_config = imputation_config.get('never_impute', {})
        never_impute_fields = never_impute_config.get(data_type, [])
        
        if never_impute_fields:
            # Find which never-impute fields are present in the DataFrame
            present_never_impute = [field for field in never_impute_fields if field in df.columns]
            if present_never_impute:
                logger.info(f"NEVER imputing critical {data_type} fields: {present_never_impute}")
        
        # Apply minimal imputation rules from rulebook
        imputation_rules = imputation_config.get('rules', {})
        data_type_rules = imputation_rules.get(data_type, {})
        
        if data_type_rules:
            logger.info(f"Applying imputation rules for {data_type}: {list(data_type_rules.keys())}")
            
            # OPTIMIZATION: Cache total count and calculate all missing counts in single scan
            total_count = df.count()
            missing_count_expressions = []
            for field in data_type_rules.keys():
                if field in df.columns:
                    missing_count_expressions.append(
                        F.sum(F.when(col(field).isNull(), 1).otherwise(0)).alias(f"missing_{field}")
                    )
            
            # Single scan to get all missing counts
            missing_counts_result = None
            if missing_count_expressions:
                missing_counts_result = df.select(missing_count_expressions).collect()[0]
            
            for field, rule_config in data_type_rules.items():
                if field in df.columns:
                    method = rule_config.get('method', 'mode')
                    condition = rule_config.get('condition', 'missing_percent < 50')
                    
                    # Get missing count from cached result
                    missing_count = missing_counts_result[f"missing_{field}"] if missing_counts_result else 0
                    missing_percent = (missing_count / total_count) * 100 if total_count > 0 else 0
                    
                    # Apply condition check
                    should_impute = True
                    if 'missing_percent < 50' in condition and missing_percent >= 50:
                        should_impute = False
                        logger.info(f"Skipping {field} imputation: {missing_percent:.1f}% missing (>=50% threshold)")
                    
                    if should_impute and missing_count > 0:
                        if method == 'mode':
                            # OPTIMIZATION: Use more efficient mode calculation
                            mode_df = df.filter(col(field).isNotNull()).groupBy(field).count().orderBy('count', ascending=False).limit(1)
                            mode_value = mode_df.first()
                            if mode_value:
                                df = df.withColumn(field, coalesce(col(field), lit(mode_value[field])))
                                logger.info(f"Imputed {field} with mode: {mode_value[field]} ({missing_percent:.1f}% missing)")
                        elif method == 'median':
                            # OPTIMIZATION: Use more efficient median calculation
                            median_value = df.filter(col(field).isNotNull()).agg(F.expr(f"percentile({field}, 0.5)")).collect()[0][0]
                            if median_value is not None:
                                df = df.withColumn(field, coalesce(col(field), lit(median_value)))
                                logger.info(f"Imputed {field} with median: {median_value} ({missing_percent:.1f}% missing)")
        
        # Ensure all original columns are preserved
        logger.info(f"Preserving all {len(df.columns)} columns after minimal imputation")
        return df

    def _drop_missing_essential_ids(self, df: DataFrame, data_type: str) -> DataFrame:
        """Drop rows with missing essential IDs."""
        essential_config = self.rulebook.get('cleaning_rules', {}).get('essential_id_drop', {})
        if not essential_config.get('enabled', True):
            return df
            
        essential_fields = essential_config.get('rules', {}).get(data_type, [])
        if essential_fields:
            existing_essential = [field for field in essential_fields if field in df.columns]
            if existing_essential:
                # OPTIMIZATION: Cache initial count once
                initial_count = df.count()
                df_cleaned = df.dropna(subset=existing_essential)
                # OPTIMIZATION: Cache final count once
                final_count = df_cleaned.count()
                removed_count = initial_count - final_count
                if removed_count > 0:
                    logger.info(f"{data_type.title()} data: Removed {removed_count} rows due to missing essential IDs: {existing_essential}")
                return df_cleaned
        return df

    def write_silver_data(self, df: DataFrame, dataset_type: str, silver_path: str,
                         storage_format: str = "csv") -> None:
        """Write silver data."""
        output_path = f"{silver_path}/{dataset_type}"
        logger.info(f"Writing {dataset_type} data to silver: {output_path}")
        
        try:
            if silver_path.startswith("s3://"):
                writer = (df.write.mode("overwrite").format(storage_format))
                if storage_format.lower() == "csv":
                    writer = writer.option("header", "true")
                writer.save(output_path)
                logger.info(f"✅ Successfully wrote to {output_path} via Spark writer")
                return

            # Local writing
            import csv
            import os
            collected_data = df.collect()
            final_count = len(collected_data)
            if final_count == 0:
                logger.warning("No data to write")
                return
                
            os.makedirs(output_path, exist_ok=True)
            output_file = os.path.join(output_path, f"data.csv")
            columns = collected_data[0].asDict().keys()
            
            with open(output_file, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=columns)
                writer.writeheader()
                for row in collected_data:
                    row_dict = row.asDict()
                    cleaned_row = {k: (str(v) if v is not None else '') for k, v in row_dict.items()}
                    writer.writerow(cleaned_row)
                    
            logger.info(f"✅ Successfully wrote {final_count} rows to {output_file}")
            
        except Exception as e:
            logger.error(f"❌ Failed to write {dataset_type} data: {e}")
            raise

    def process_all_datasets(self, bronze_path: str, silver_path: str) -> None:
        """Process all datasets with pipeline."""
        if self.input_format is None:
            self.detect_input_format(bronze_path)
        
        logger.info(f"🚀 Starting processing pipeline for {self.input_format.upper()} format")
        
        # Get customer batching configuration
        batching_config = self.rulebook.get('output', {}).get('customer_batching', {})
        batching_enabled = batching_config.get('enabled', False)
        customers_per_batch = batching_config.get('customers_per_batch', 500)
        
        if batching_enabled:
            logger.info(f"🔄 Customer batching is enabled - {customers_per_batch} customers per batch")
            self._process_with_batching(bronze_path, silver_path, customers_per_batch)
        else:
            # Original non-batched processing
            bronze_data = self.load_bronze_data(bronze_path)
            
            if self.input_format == 'json':
                self._process_json_pipeline(bronze_data, silver_path)
            elif self.input_format == 'csv':
                self._process_csv_pipeline(bronze_data, silver_path)
            else:
                raise ValueError(f"Unsupported input format: {self.input_format}")
                
    def _process_with_batching(self, bronze_path: str, silver_path: str, customers_per_batch: int) -> None:
        """Process data in batches to optimize memory usage.
        Loads, processes, and writes one batch at a time to minimize memory footprint.
        """
        logger.info(f"🔄 Processing data in batches of {customers_per_batch} customers")
        
        # First, we need to get a list of all customer IDs without loading all data
        logger.info("🔍 Scanning for all customer IDs")
        all_customer_ids = self._get_all_customer_ids(bronze_path)
        total_customers = len(all_customer_ids)
        
        if total_customers == 0:
            logger.warning("⚠️ No customers found, cannot perform batched processing")
            return
            
        logger.info(f"📊 Found {total_customers} total customers")
        
        # Calculate number of batches
        num_batches = (total_customers + customers_per_batch - 1) // customers_per_batch
        logger.info(f"📊 Will create {num_batches} batch(es)")
        
        # Process external dataset separately (not batched)
        logger.info("📊 Processing external dataset (not batched)")
        external_data = self._load_external_dataset(bronze_path)
        if external_data and external_data.count() > 0:
            external_df_cleaned = self.clean_data(external_data, 'external')
            external_filename = self.get_timestamped_filename('external', 'json' if self.input_format == 'json' else 'csv')
            external_output_path = f"{silver_path}/{external_filename}"
            
            if self.input_format == 'json':
                self._write_single_json_file(external_df_cleaned, external_output_path, silver_path)
            else:
                self._write_single_csv_file(external_df_cleaned, external_output_path, silver_path)
                
            logger.info(f"✅ Processed external dataset with {external_df_cleaned.count()} rows")
        
        # Process each batch
        for batch_num in range(num_batches):
            batch_suffix = f"-batch-{batch_num + 1}"
            start_idx = batch_num * customers_per_batch
            end_idx = min((batch_num + 1) * customers_per_batch, total_customers)
            
            # Get customer IDs for this batch
            batch_customer_ids = all_customer_ids[start_idx:end_idx]
            logger.info(f"📊 Processing batch {batch_num + 1}/{num_batches} with {len(batch_customer_ids)} customers")
            
            # Load data for just this batch
            batch_data = self._load_batch_data(bronze_path, batch_customer_ids)
            
            # Clean each dataset in the batch
            cleaned_batch_data = {}
            for dataset_type, df in batch_data.items():
                # OPTIMIZATION: Cache count once and reuse
                df_count = df.count()
                if df_count > 0:
                    logger.info(f"🔍 Cleaning {dataset_type} dataset for batch {batch_num + 1}")
                    cleaned_df = self.clean_data(df, dataset_type)
                    cleaned_batch_data[dataset_type] = cleaned_df
                    
            # Write the batch data
            if self.input_format == 'json':
                self._write_batch_json_data(cleaned_batch_data, silver_path, batch_suffix)
            else:
                self._write_batch_csv_data(cleaned_batch_data, silver_path, batch_suffix)
                
            # Clear memory after each batch
            batch_data = None
            cleaned_batch_data = None
            
            # Force garbage collection
            import gc
            gc.collect()
            
            logger.info(f"✅ Completed processing batch {batch_num + 1}/{num_batches}")
            
        logger.info(f"✅ All {num_batches} batches processed successfully")

    def _process_json_pipeline(self, bronze_data: Dict[str, DataFrame], silver_path: str) -> None:
        """Process JSON data with reassembly."""
        logger.info("📊 Processing JSON pipeline")
        
        # Clean each dataset separately
        cleaned_datasets = {}
        for dataset_type, df in bronze_data.items():
            if df.count() > 0:
                logger.info(f"Cleaning {dataset_type} dataset...")
                cleaned_df = self.clean_data(df, dataset_type)
                cleaned_datasets[dataset_type] = cleaned_df
                self.processed_datasets[dataset_type] = cleaned_df
            else:
                logger.warning(f"Skipping empty {dataset_type} dataset")
                cleaned_datasets[dataset_type] = df
        
        # Write each dataset as a separate JSON file
        self._write_separate_json_files(cleaned_datasets, silver_path)

    def _process_csv_pipeline(self, bronze_data: Dict[str, DataFrame], silver_path: str) -> None:
        """Process CSV data with output."""
        logger.info("📊 Processing CSV pipeline")
        
        # Clean each dataset separately
        cleaned_datasets = {}
        for dataset_type, df in bronze_data.items():
            # OPTIMIZATION: Cache count once and reuse
            df_count = df.count()
            if df_count > 0:
                logger.info(f"🔍 Processing {dataset_type} dataset with {df_count} rows and {len(df.columns)} columns")
                logger.info(f"   Columns: {df.columns}")
                
                # Detect data type before cleaning
                detected_type = self.detect_data_type(df)
                logger.info(f"   Detected data type: {detected_type}")
                
                cleaned_df = self.clean_data(df, dataset_type)
                cleaned_datasets[dataset_type] = cleaned_df
                self.processed_datasets[dataset_type] = cleaned_df
                
                # OPTIMIZATION: Cache cleaned count once
                cleaned_count = cleaned_df.count()
                logger.info(f"✅ {dataset_type} dataset cleaned: {cleaned_count} rows remaining")
            else:
                logger.warning(f"Skipping empty {dataset_type} dataset")
                cleaned_datasets[dataset_type] = df
        
        # Write as separate CSV files
        self._write_separate_csv_files(cleaned_datasets, silver_path)

    def _write_separate_csv_files(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str) -> None:
        """Write cleaned datasets as separate CSV files.
        """
        logger.info("📄 Writing separate CSV files for each dataset")
        
        # Get part file merger configuration (for logging only)
        merger_config = self.rulebook.get('output', {}).get('part_file_merger', {})
        merger_enabled = merger_config.get('enabled', True)
        
        # Get customer batching configuration
        batching_config = self.rulebook.get('output', {}).get('customer_batching', {})
        batching_enabled = batching_config.get('enabled', False)
        customers_per_batch = batching_config.get('customers_per_batch', 500)
        
        if merger_enabled:
            logger.info("ℹ️ Part file merger is enabled - will merge part files in post-processing step")
            
        if batching_enabled:
            logger.info(f"🔄 Customer batching is enabled - {customers_per_batch} customers per batch")
            self._write_batched_csv_files(cleaned_datasets, silver_path, customers_per_batch)
        else:
            # Original non-batched logic
            for dataset_type, df in cleaned_datasets.items():
                # OPTIMIZATION: Cache count once and reuse
                df_count = df.count()
                if df_count > 0:
                    filename = self.get_timestamped_filename(dataset_type, 'csv')
                    output_path = f"{silver_path}/{filename}"
                    
                    try:
                        if silver_path.startswith("s3://"):
                            # For S3, remove .csv extension to avoid .csv directory names
                            s3_output_path = output_path[:-4] if output_path.endswith('.csv') else output_path
                            df.write.mode("overwrite").option("header", "true").csv(s3_output_path)
                            logger.info(f"✅ Wrote {dataset_type} CSV to S3: {s3_output_path}")
                        else:
                            # For local files, always write as single file
                            os.makedirs(silver_path, exist_ok=True)
                            # Ensure all columns are preserved when converting to pandas
                            pandas_df = df.toPandas()
                            logger.info(f"Preserving {len(pandas_df.columns)} columns when writing CSV: {list(pandas_df.columns)}")
                            pandas_df.to_csv(output_path, index=False)
                            logger.info(f"✅ Wrote {dataset_type} CSV to local: {output_path}")
                            
                    except Exception as e:
                        logger.error(f"❌ Failed to write {dataset_type} CSV: {e}")
                        raise
                else:
                    logger.warning(f"Skipping empty {dataset_type} dataset for CSV output")

    def _write_separate_json_files(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str) -> None:
        """Write each dataset as a separate JSON file with all fields intact.
        """
        logger.info("📄 Writing separate JSON files for each dataset")
        
        # Get part file merger configuration (for logging only)
        merger_config = self.rulebook.get('output', {}).get('part_file_merger', {})
        merger_enabled = merger_config.get('enabled', True)
        
        # Get customer batching configuration
        batching_config = self.rulebook.get('output', {}).get('customer_batching', {})
        batching_enabled = batching_config.get('enabled', False)
        customers_per_batch = batching_config.get('customers_per_batch', 500)
        
        if merger_enabled:
            logger.info("ℹ️ Part file merger is enabled - will merge part files in post-processing step")
            
        if batching_enabled:
            logger.info(f"🔄 Customer batching is enabled - {customers_per_batch} customers per batch")
            self._write_batched_json_files(cleaned_datasets, silver_path, customers_per_batch)
        else:
            # Original non-batched logic
            try:
                # Write collections data (main customer data)
                collections_df = cleaned_datasets.get('collections', self.spark.createDataFrame([], StructType([])))
                if collections_df.count() > 0:
                    collections_filename = self.get_timestamped_filename('collections', 'json')
                    collections_output_path = f"{silver_path}/{collections_filename}"
                    
                    if silver_path.startswith("s3://"):
                        # For S3, remove .json extension to avoid .json directory names
                        s3_output_path = collections_output_path[:-5] if collections_output_path.endswith('.json') else collections_output_path
                        collections_df.write.mode("overwrite").json(s3_output_path)
                        logger.info(f"✅ Wrote collections JSON to S3: {s3_output_path}")
                    else:
                        os.makedirs(silver_path, exist_ok=True)
                        # Write as proper JSON array with commas
                        pandas_df = collections_df.toPandas()
                        pandas_df.to_json(collections_output_path, orient='records', indent=2)
                        logger.info(f"✅ Wrote collections JSON array to local: {collections_output_path}")
                
                # Write transactions data separately
                transactions_df = cleaned_datasets.get('transactions', self.spark.createDataFrame([], StructType([])))
                if transactions_df.count() > 0:
                    transactions_filename = self.get_timestamped_filename('transactions', 'json')
                    transactions_output_path = f"{silver_path}/{transactions_filename}"
                    
                    if silver_path.startswith("s3://"):
                        # For S3, remove .json extension to avoid .json directory names
                        s3_output_path = transactions_output_path[:-5] if transactions_output_path.endswith('.json') else transactions_output_path
                        transactions_df.write.mode("overwrite").json(s3_output_path)
                        logger.info(f"✅ Wrote transactions JSON to S3: {s3_output_path}")
                    else:
                        os.makedirs(silver_path, exist_ok=True)
                        # Write as proper JSON array with commas
                        pandas_df = transactions_df.toPandas()
                        pandas_df.to_json(transactions_output_path, orient='records', indent=2)
                        logger.info(f"✅ Wrote transactions JSON array to local: {transactions_output_path}")
                
                # Write utility data separately
                utility_df = cleaned_datasets.get('utility', self.spark.createDataFrame([], StructType([])))
                if utility_df.count() > 0:
                    utility_filename = self.get_timestamped_filename('utility', 'json')
                    utility_output_path = f"{silver_path}/{utility_filename}"
                    
                    if silver_path.startswith("s3://"):
                        # For S3, remove .json extension to avoid .json directory names
                        s3_output_path = utility_output_path[:-5] if utility_output_path.endswith('.json') else utility_output_path
                        utility_df.write.mode("overwrite").json(s3_output_path)
                        logger.info(f"✅ Wrote utility JSON to S3: {s3_output_path}")
                    else:
                        os.makedirs(silver_path, exist_ok=True)
                        # Write as proper JSON array with commas
                        pandas_df = utility_df.toPandas()
                        pandas_df.to_json(utility_output_path, orient='records', indent=2)
                        logger.info(f"✅ Wrote utility JSON array to local: {utility_output_path}")
                
                # Write external dataset separately
                external_df = cleaned_datasets.get('external', self.spark.createDataFrame([], StructType([])))
                if external_df.count() > 0:
                    external_filename = self.get_timestamped_filename('external', 'json')
                    external_output_path = f"{silver_path}/{external_filename}"
                    
                    if silver_path.startswith("s3://"):
                        # For S3, remove .json extension to avoid .json directory names
                        s3_output_path = external_output_path[:-5] if external_output_path.endswith('.json') else external_output_path
                        external_df.write.mode("overwrite").json(s3_output_path)
                        logger.info(f"✅ Wrote external JSON to S3: {s3_output_path}")
                    else:
                        os.makedirs(silver_path, exist_ok=True)
                        # Write as proper JSON array with commas
                        pandas_df = external_df.toPandas()
                        pandas_df.to_json(external_output_path, orient='records', indent=2)
                        logger.info(f"✅ Wrote external JSON array to local: {external_output_path}")
                        
            except Exception as e:
                logger.error(f"❌ Failed to write separate JSON files: {e}")
                raise

    def _reassemble_json(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str) -> None:
        """JSON reassembly that properly preserves all nested records."""
        logger.info("🔄 Reassembling JSON structure")
        
        try:
            collections_df = cleaned_datasets.get('collections', self.spark.createDataFrame([], StructType([])))
            transactions_df = cleaned_datasets.get('transactions', self.spark.createDataFrame([], StructType([])))
            utility_df = cleaned_datasets.get('utility', self.spark.createDataFrame([], StructType([])))
            
            # OPTIMIZATION: Cache all counts at once to avoid multiple scans
            collections_count = collections_df.count()
            transactions_count = transactions_df.count()
            utility_count = utility_df.count()
            
            logger.info(f"Collections DataFrame count: {collections_count}")
            logger.info(f"Transactions DataFrame count: {transactions_count}")
            logger.info(f"Utility DataFrame count: {utility_count}")
            
            # Group transactions by customer_id - preserve ALL records with correct column order
            if transactions_count > 0:
                logger.info("Grouping transactions by customer_id...")
                
                # Define expected column order for transactions to match original data_collector
                expected_transaction_columns = [
                    "invoice_id", "customer_id", "invoice_date", "invoice_amount", "due_date",
                    "payment_date", "paid_amount", "days_late", "notification_channel", 
                    "payment_channel", "payment_method", "is_installment", "auto_payment",
                    "reminder_count", "reminder_dates", "partial_payment_history"
                ]
                
                # Filter to only include columns that exist in the data and maintain order
                available_transaction_cols = [c for c in expected_transaction_columns if c in transactions_df.columns]
                logger.info(f"Transaction columns to group (ordered): {available_transaction_cols}")
                
                # Create struct with properly ordered transaction fields
                transaction_struct = struct(*[col(c) for c in available_transaction_cols if c != 'customer_id'])
                
                # Group by customer_id and collect all transactions
                transactions_grouped = transactions_df.groupBy("customer_id") \
                    .agg(collect_list(transaction_struct).alias("invoice_payment_transactions"))
                
                # Debug: Check transaction counts per customer
                transaction_counts = transactions_grouped.withColumn("transaction_count", size(col("invoice_payment_transactions")))
                sample_transactions = transaction_counts.select('customer_id', 'transaction_count').limit(5)
                sample_transaction_rows = sample_transactions.take(5)
                logger.info(f"Sample transaction counts (first 5): {[row.asDict() for row in sample_transaction_rows]}")
                
            else:
                logger.info("No transactions found, creating empty transactions column")
                empty_transactions = collections_df.select("customer_id") \
                    .withColumn("invoice_payment_transactions", lit(None).cast("array<struct<>>"))
                transactions_grouped = empty_transactions
            
            # Group utility data by customer_id - preserve ALL records with correct column order
            if utility_count > 0:
                logger.info("Grouping utility data by customer_id...")
                
                # Define expected column order for utility data to match original data_collector
                expected_utility_columns = [
                    "meter_id", "customer_id", "reading_date", "consumption_value", 
                    "consumption_type", "tariff_type", "peak_consumption", 
                    "avg_daily_consumption", "consumption_trend", "seasonal_factors",
                    "payment_behavior_prediction"
                ]
                
                # Filter to only include columns that exist in the data and maintain order
                available_utility_cols = [c for c in expected_utility_columns if c in utility_df.columns]
                logger.info(f"Utility columns to group (ordered): {available_utility_cols}")
                
                # Create struct with properly ordered utility fields
                utility_struct = struct(*[col(c) for c in available_utility_cols if c != 'customer_id'])
                
                # Group by customer_id and collect all utility records
                utility_grouped = utility_df.groupBy("customer_id") \
                    .agg(collect_list(utility_struct).alias("utility_consumption_data"))
                
                # Debug: Check utility counts per customer
                utility_counts = utility_grouped.withColumn("utility_count", size(col("utility_consumption_data")))
                sample_utility = utility_counts.select('customer_id', 'utility_count').limit(5)
                sample_utility_rows = sample_utility.take(5)
                logger.info(f"Sample utility counts (first 5): {[row.asDict() for row in sample_utility_rows]}")
                
            else:
                logger.info("No utility data found, creating empty utility column")
                empty_utility = collections_df.select("customer_id") \
                    .withColumn("utility_consumption_data", lit(None).cast("array<struct<>>"))
                utility_grouped = empty_utility
            
            # Join all data together
            logger.info("Joining collections with grouped transactions and utility data...")
            final_df = collections_df \
                .join(transactions_grouped, ["customer_id"], "left") \
                .join(utility_grouped, ["customer_id"], "left")
            
            # Ensure proper column order for the final result to match original data_collector
            expected_collections_columns = [
                "customer_id", "customer_type", "subscription_start_date", "birth_date",
                "age", "gender", "city", "district", "postal_code", "utility_type",
                "income_bracket", "employment_status", "number_of_dependents", 
                "contact_preference", "invoice_payment_transactions", "utility_consumption_data"
            ]
            
            # Reorder columns to match expected order
            available_collections_cols = [c for c in expected_collections_columns if c in final_df.columns]
            final_df = final_df.select(*available_collections_cols)
            
            logger.info(f"Final DataFrame count: {final_df.count()}")
            logger.info(f"Final DataFrame columns (ordered): {final_df.columns}")
            
            # Generate timestamped filename
            output_filename = self.get_timestamped_filename('collections', 'json')
            output_path = f"{silver_path}/{output_filename}"
            
            # Write JSON output
            if silver_path.startswith("s3://"):
                # For S3, remove .json extension to avoid .json directory names
                s3_output_path = output_path[:-5] if output_path.endswith('.json') else output_path
                final_df.write.mode("overwrite").json(s3_output_path)
                logger.info(f"✅ Wrote JSON to S3: {s3_output_path}")
            else:
                os.makedirs(silver_path, exist_ok=True)
                # Write as proper JSON array with commas
                pandas_df = final_df.toPandas()
                pandas_df.to_json(output_path, orient='records', indent=2)
                logger.info(f"✅ Wrote JSON array to local: {output_path}")
            
            # Write external dataset separately with proper column ordering
            external_df = cleaned_datasets.get('external', self.spark.createDataFrame([], StructType([])))
            if external_df.count() > 0:
                # Ensure proper column order for external data to match original data_collector
                expected_external_columns = [
                    "date", "city", "district", "temperature_celsius", "economic_index",
                    "grid_status", "public_holiday", "utility_type", "peak_demand_hours"
                ]
                
                # Reorder columns to match expected order
                available_external_cols = [c for c in expected_external_columns if c in external_df.columns]
                external_df = external_df.select(*available_external_cols)
                
                external_filename = self.get_timestamped_filename('external', 'json')
                external_output_path = f"{silver_path}/{external_filename}"
                
                if silver_path.startswith("s3://"):
                    # For S3, remove .json extension to avoid .json directory names
                    s3_output_path = external_output_path[:-5] if external_output_path.endswith('.json') else external_output_path
                    external_df.write.mode("overwrite").json(s3_output_path)
                else:
                    # Write as proper JSON array with commas
                    pandas_df = external_df.toPandas()
                    pandas_df.to_json(external_output_path, orient='records', indent=2)
                    
        except Exception as e:
            logger.error(f"❌ Failed to reassemble JSON: {e}")
            raise

    def _write_csv_output(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str) -> None:
        """Write cleaned datasets as CSV files with proper column ordering."""
        logger.info("📄 Writing CSV output")
        
        # Define expected column orders for each dataset type
        expected_column_orders = {
            'collections': [
                "customer_id", "customer_type", "subscription_start_date", "birth_date",
                "age", "gender", "city", "district", "postal_code", "utility_type",
                "income_bracket", "employment_status", "number_of_dependents", "contact_preference"
            ],
            'transactions': [
                "invoice_id", "customer_id", "invoice_date", "invoice_amount", "due_date",
                "payment_date", "paid_amount", "days_late", "notification_channel", 
                "payment_channel", "payment_method", "is_installment", "auto_payment",
                "reminder_count", "reminder_dates", "partial_payment_history"
            ],
            'utility': [
                "meter_id", "customer_id", "reading_date", "consumption_value", 
                "consumption_type", "tariff_type", "peak_consumption", 
                "avg_daily_consumption", "consumption_trend", "seasonal_factors",
                "payment_behavior_prediction"
            ],
            'external': [
                "date", "city", "district", "temperature_celsius", "economic_index",
                "grid_status", "public_holiday", "utility_type", "peak_demand_hours"
            ]
        }
        
        for dataset_type, df in cleaned_datasets.items():
            if df.count() > 0:
                # Reorder columns to match expected order
                expected_cols = expected_column_orders.get(dataset_type, df.columns)
                available_cols = [c for c in expected_cols if c in df.columns]
                df_ordered = df.select(*available_cols)
                
                filename = self.get_timestamped_filename(dataset_type, 'csv')
                output_path = f"{silver_path}/{filename}"
                
                try:
                    if silver_path.startswith("s3://"):
                        # For S3, remove .csv extension to avoid .csv directory names
                        s3_output_path = output_path[:-4] if output_path.endswith('.csv') else output_path
                        df_ordered.write.mode("overwrite").option("header", "true").csv(s3_output_path)
                        logger.info(f"✅ Wrote {dataset_type} CSV to S3: {s3_output_path}")
                    else:
                        os.makedirs(silver_path, exist_ok=True)
                        df_ordered.toPandas().to_csv(output_path, index=False)
                        logger.info(f"✅ Wrote {dataset_type} CSV to local: {output_path}")
                        
                except Exception as e:
                    logger.error(f"❌ Failed to write {dataset_type} CSV: {e}")
                    raise

    def get_timestamped_filename(self, dataset_type: str, format_type: str, batch_suffix: str = "") -> str:
        """Generate timestamped filename with optional batch suffix using rulebook configuration."""
        # Use job timestamp if available, otherwise generate new one
        if self.job_timestamp:
            timestamp = self.job_timestamp
            logger.info(f"🕐 Using job timestamp for filename: {timestamp}")
        else:
            # Fallback to generating new timestamp
            output_config = self.rulebook.get('output_naming', {})
            timestamp_format = output_config.get('timestamp_format', 'YYYYMMDD_HHMM')
            
            # Convert rulebook format to Python strftime format
            format_mapping = {
                'YYYYMMDD_HHMM': '%Y%m%d_%H%M',
                'YYYY-MM-DD_HH-MM': '%Y-%m-%d_%H-%M',
                'YYYYMMDD': '%Y%m%d'
            }
            python_format = format_mapping.get(timestamp_format, '%Y%m%d_%H%M')
            timestamp = datetime.now().strftime(python_format)
            logger.info(f"🕐 Generated new timestamp for filename: {timestamp}")
        
        if format_type.lower() == 'json':
            if dataset_type == 'external':
                return f'collections_external_{timestamp}{batch_suffix}.json'
            elif dataset_type == 'collections':
                return f'collections_customer_{timestamp}{batch_suffix}.json'
            else:
                return f'collections_{dataset_type}_{timestamp}{batch_suffix}.json'
        else:  # CSV
            if dataset_type == 'collections':
                return f'collections_customer_{timestamp}{batch_suffix}.csv'
            else:
                return f'collections_{dataset_type}_{timestamp}{batch_suffix}.csv'


    def _write_batched_csv_files(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str, customers_per_batch: int) -> None:
        """Write CSV datasets in customer batches to ensure customer data integrity."""
        logger.info(f"📊 Writing CSV datasets in batches of {customers_per_batch} customers")
        
        # Get collections dataset (contains customer IDs)
        collections_df = cleaned_datasets.get('collections', self.spark.createDataFrame([], StructType([])))
        if collections_df.count() == 0:
            logger.warning("⚠️ No collections data found, cannot perform customer batching")
            # Fall back to non-batched write
            for dataset_type, df in cleaned_datasets.items():
                if df.count() > 0:
                    filename = self.get_timestamped_filename(dataset_type, 'csv')
                    output_path = f"{silver_path}/{filename}"
                    self._write_single_csv_file(df, output_path, silver_path)
            return
        
        # Get total number of customers
        total_customers = collections_df.select("customer_id").distinct().count()
        logger.info(f"📊 Total unique customers: {total_customers}")
        
        # Calculate number of batches
        num_batches = (total_customers + customers_per_batch - 1) // customers_per_batch
        logger.info(f"📊 Will create {num_batches} batch(es)")
        
        # Get ordered list of all customer IDs
        customer_ids = collections_df.select("customer_id").distinct().orderBy("customer_id").collect()
        customer_ids = [row["customer_id"] for row in customer_ids]
        
        # Process each batch
        for batch_num in range(num_batches):
            batch_suffix = f"-batch-{batch_num + 1}"
            start_idx = batch_num * customers_per_batch
            end_idx = min((batch_num + 1) * customers_per_batch, total_customers)
            
            # Get customer IDs for this batch
            batch_customer_ids = customer_ids[start_idx:end_idx]
            logger.info(f"📊 Processing batch {batch_num + 1}/{num_batches} with {len(batch_customer_ids)} customers")
            
            # Filter each dataset to only include customers in this batch
            for dataset_type, df in cleaned_datasets.items():
                if df.count() == 0:
                    continue
                    
                # External dataset doesn't need batching
                if dataset_type == 'external':
                    if batch_num == 0:  # Only write external dataset once
                        filename = self.get_timestamped_filename(dataset_type, 'csv')
                        output_path = f"{silver_path}/{filename}"
                        self._write_single_csv_file(df, output_path, silver_path)
                    continue
                
                # Filter dataset to only include customers in this batch
                if "customer_id" in df.columns:
                    batch_df = df.filter(col("customer_id").isin(batch_customer_ids))
                    if batch_df.count() > 0:
                        filename = self.get_timestamped_filename(dataset_type, 'csv', batch_suffix)
                        output_path = f"{silver_path}/{filename}"
                        self._write_single_csv_file(batch_df, output_path, silver_path)
                        logger.info(f"✅ Wrote {dataset_type} CSV batch {batch_num + 1}/{num_batches} with {batch_df.count()} rows")
                    else:
                        logger.warning(f"⚠️ No {dataset_type} data for batch {batch_num + 1}")
                else:
                    logger.warning(f"⚠️ Dataset {dataset_type} does not have customer_id column, cannot batch")
    
    def _write_single_csv_file(self, df: DataFrame, output_path: str, silver_path: str) -> None:
        """Write a single CSV file, handling S3 vs local paths."""
        try:
            if silver_path.startswith("s3://"):
                # For S3, remove .csv extension to avoid .csv directory names
                s3_output_path = output_path[:-4] if output_path.endswith('.csv') else output_path
                df.write.mode("overwrite").option("header", "true").csv(s3_output_path)
            else:
                # For local files, always write as single file
                os.makedirs(os.path.dirname(output_path), exist_ok=True)
                df.toPandas().to_csv(output_path, index=False)
        except Exception as e:
            logger.error(f"❌ Failed to write CSV: {e}")
            raise

    def _write_batched_json_files(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str, customers_per_batch: int) -> None:
        """Write JSON datasets in customer batches to ensure customer data integrity."""
        logger.info(f"📊 Writing JSON datasets in batches of {customers_per_batch} customers")
        
        # Get collections dataset (contains customer IDs)
        collections_df = cleaned_datasets.get('collections', self.spark.createDataFrame([], StructType([])))
        if collections_df.count() == 0:
            logger.warning("⚠️ No collections data found, cannot perform customer batching")
            # Fall back to non-batched write
            self._write_separate_json_files_without_batching(cleaned_datasets, silver_path)
            return
        
        # Get total number of customers
        total_customers = collections_df.select("customer_id").distinct().count()
        logger.info(f"📊 Total unique customers: {total_customers}")
        
        # Calculate number of batches
        num_batches = (total_customers + customers_per_batch - 1) // customers_per_batch
        logger.info(f"📊 Will create {num_batches} batch(es)")
        
        # Get ordered list of all customer IDs
        customer_ids = collections_df.select("customer_id").distinct().orderBy("customer_id").collect()
        customer_ids = [row["customer_id"] for row in customer_ids]
        
        # Process each batch
        for batch_num in range(num_batches):
            batch_suffix = f"-batch-{batch_num + 1}"
            start_idx = batch_num * customers_per_batch
            end_idx = min((batch_num + 1) * customers_per_batch, total_customers)
            
            # Get customer IDs for this batch
            batch_customer_ids = customer_ids[start_idx:end_idx]
            logger.info(f"📊 Processing batch {batch_num + 1}/{num_batches} with {len(batch_customer_ids)} customers")
            
            # External dataset doesn't need batching
            external_df = cleaned_datasets.get('external', self.spark.createDataFrame([], StructType([])))
            if external_df.count() > 0 and batch_num == 0:  # Only write external dataset once
                external_filename = self.get_timestamped_filename('external', 'json')
                external_output_path = f"{silver_path}/{external_filename}"
                self._write_single_json_file(external_df, external_output_path, silver_path)
            
            # Process collections data for this batch
            batch_collections_df = collections_df.filter(col("customer_id").isin(batch_customer_ids))
            if batch_collections_df.count() > 0:
                collections_filename = self.get_timestamped_filename('collections', 'json', batch_suffix)
                collections_output_path = f"{silver_path}/{collections_filename}"
                self._write_single_json_file(batch_collections_df, collections_output_path, silver_path)
                logger.info(f"✅ Wrote collections JSON batch {batch_num + 1}/{num_batches} with {batch_collections_df.count()} rows")
            
            # Process transactions data for this batch
            transactions_df = cleaned_datasets.get('transactions', self.spark.createDataFrame([], StructType([])))
            if transactions_df.count() > 0:
                batch_transactions_df = transactions_df.filter(col("customer_id").isin(batch_customer_ids))
                if batch_transactions_df.count() > 0:
                    transactions_filename = self.get_timestamped_filename('transactions', 'json', batch_suffix)
                    transactions_output_path = f"{silver_path}/{transactions_filename}"
                    self._write_single_json_file(batch_transactions_df, transactions_output_path, silver_path)
                    logger.info(f"✅ Wrote transactions JSON batch {batch_num + 1}/{num_batches} with {batch_transactions_df.count()} rows")
            
            # Process utility data for this batch
            utility_df = cleaned_datasets.get('utility', self.spark.createDataFrame([], StructType([])))
            if utility_df.count() > 0:
                batch_utility_df = utility_df.filter(col("customer_id").isin(batch_customer_ids))
                if batch_utility_df.count() > 0:
                    utility_filename = self.get_timestamped_filename('utility', 'json', batch_suffix)
                    utility_output_path = f"{silver_path}/{utility_filename}"
                    self._write_single_json_file(batch_utility_df, utility_output_path, silver_path)
                    logger.info(f"✅ Wrote utility JSON batch {batch_num + 1}/{num_batches} with {batch_utility_df.count()} rows")
    
    def _write_single_json_file(self, df: DataFrame, output_path: str, silver_path: str) -> None:
        """Write a single JSON file with proper JSON array format, handling S3 vs local paths."""
        try:
            if silver_path.startswith("s3://"):
                # For S3, remove .json extension from output_path to avoid .json directory names
                # Spark will create a directory with the exact name provided
                if output_path.endswith('.json'):
                    s3_output_path = output_path[:-5]  # Remove .json extension
                else:
                    s3_output_path = output_path
                
                # Use standard Spark writer (will create part files)
                df.write.mode("overwrite").json(s3_output_path)
                logger.info(f"✅ Wrote JSON to S3 directory: {s3_output_path}")
            else:
                # For local files, write as proper JSON array with commas
                os.makedirs(os.path.dirname(output_path), exist_ok=True)
                
                # Convert to pandas and write as proper JSON array
                pandas_df = df.toPandas()
                pandas_df.to_json(output_path, orient='records', indent=2)
                logger.info(f"✅ Wrote JSON array to local: {output_path}")
        except Exception as e:
            logger.error(f"❌ Failed to write JSON: {e}")
            raise
    
    def _write_separate_json_files_without_batching(self, cleaned_datasets: Dict[str, DataFrame], silver_path: str) -> None:
        """Write separate JSON files without batching (fallback method)."""
        try:
            # Write collections data (main customer data)
            collections_df = cleaned_datasets.get('collections', self.spark.createDataFrame([], StructType([])))
            if collections_df.count() > 0:
                collections_filename = self.get_timestamped_filename('collections', 'json')
                collections_output_path = f"{silver_path}/{collections_filename}"
                self._write_single_json_file(collections_df, collections_output_path, silver_path)
            
            # Write transactions data separately
            transactions_df = cleaned_datasets.get('transactions', self.spark.createDataFrame([], StructType([])))
            if transactions_df.count() > 0:
                transactions_filename = self.get_timestamped_filename('transactions', 'json')
                transactions_output_path = f"{silver_path}/{transactions_filename}"
                self._write_single_json_file(transactions_df, transactions_output_path, silver_path)
            
            # Write utility data separately
            utility_df = cleaned_datasets.get('utility', self.spark.createDataFrame([], StructType([])))
            if utility_df.count() > 0:
                utility_filename = self.get_timestamped_filename('utility', 'json')
                utility_output_path = f"{silver_path}/{utility_filename}"
                self._write_single_json_file(utility_df, utility_output_path, silver_path)
            
            # Write external dataset separately
            external_df = cleaned_datasets.get('external', self.spark.createDataFrame([], StructType([])))
            if external_df.count() > 0:
                external_filename = self.get_timestamped_filename('external', 'json')
                external_output_path = f"{silver_path}/{external_filename}"
                self._write_single_json_file(external_df, external_output_path, silver_path)
                
        except Exception as e:
            logger.error(f"❌ Failed to write separate JSON files: {e}")
            raise

    def _get_all_customer_ids(self, bronze_path: str) -> List[str]:
        """Extract all unique customer IDs without loading full datasets.
        Uses efficient Spark SQL to scan only the customer_id column.
        """
        logger.info(f"Extracting all unique customer IDs from {bronze_path}")
        
        try:
            if self.input_format == 'json':
                return self._get_all_customer_ids_json(bronze_path)
            else:  # CSV
                return self._get_all_customer_ids_csv(bronze_path)
        except Exception as e:
            logger.error(f"❌ Failed to extract customer IDs: {e}")
            return []
    
    def _get_all_customer_ids_json(self, bronze_path: str) -> List[str]:
        """Extract all unique customer IDs from JSON files."""
        # For JSON, we need to check the collections dataset
        json_glob = f"{bronze_path}/collections_dataset*.json"
        
        try:
            # Use a minimal schema to only read the customer_id column
            from pyspark.sql.types import StructType, StructField, StringType
            minimal_schema = StructType([StructField("customer_id", StringType(), True)])
            
            # Read only the customer_id column
            if bronze_path.startswith("s3://"):
                df = self.spark.read.schema(minimal_schema).option("multiLine", "true").json(json_glob)
            else:
                actual_files = glob.glob(json_glob)
                if not actual_files:
                    logger.warning(f"No files found matching pattern: {json_glob}")
                    return []
                df = self.spark.read.schema(minimal_schema).option("multiLine", "true").json(actual_files[0])
            
            # Extract and sort customer IDs
            customer_ids = [row["customer_id"] for row in df.select("customer_id").distinct().orderBy("customer_id").collect()]
            logger.info(f"Found {len(customer_ids)} unique customer IDs in JSON data")
            return customer_ids
            
        except Exception as e:
            logger.error(f"❌ Failed to extract customer IDs from JSON: {e}")
            return []
    
    def _get_all_customer_ids_csv(self, bronze_path: str) -> List[str]:
        """Extract all unique customer IDs from CSV files."""
        # For CSV, check the customers file
        csv_glob = f"{bronze_path}/*customers*.csv"
        
        try:
            # Use a minimal schema to only read the customer_id column
            from pyspark.sql.types import StructType, StructField, StringType
            minimal_schema = StructType([StructField("customer_id", StringType(), True)])
            
            # Read only the customer_id column
            if bronze_path.startswith("s3://"):
                import boto3
                s3 = boto3.client('s3')
                bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                prefix = prefix.rstrip('/') + '/'
                
                response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                csv_files = []
                if 'Contents' in response:
                    for obj in response['Contents']:
                        key = obj['Key']
                        if key.endswith('.csv') and 'customers' in key:
                            csv_files.append(f"s3://{bucket}/{key}")
                
                if not csv_files:
                    logger.warning(f"No customer CSV files found in {bronze_path}")
                    return []
                    
                df = self.spark.read.schema(minimal_schema).option("header", "true").csv(csv_files[0])
            else:
                actual_files = glob.glob(csv_glob)
                if not actual_files:
                    logger.warning(f"No files found matching pattern: {csv_glob}")
                    return []
                df = self.spark.read.schema(minimal_schema).option("header", "true").csv(actual_files[0])
            
            # Extract and sort customer IDs
            customer_ids = [row["customer_id"] for row in df.select("customer_id").distinct().orderBy("customer_id").collect()]
            logger.info(f"Found {len(customer_ids)} unique customer IDs in CSV data")
            return customer_ids
            
        except Exception as e:
            logger.error(f"❌ Failed to extract customer IDs from CSV: {e}")
            return []
    
    def _load_external_dataset(self, bronze_path: str) -> DataFrame:
        """Load only the external dataset."""
        logger.info(f"Loading external dataset from {bronze_path}")
        
        try:
            if self.input_format == 'json':
                external_glob = f"{bronze_path}/collections_external_dataset*.json"
                
                if bronze_path.startswith("s3://"):
                    external_df = self.spark.read.option("multiLine", "true").json(external_glob)
                else:
                    external_files = glob.glob(external_glob)
                    if not external_files:
                        logger.warning(f"No external dataset files found matching pattern: {external_glob}")
                        return self.spark.createDataFrame([], StructType([]))
                    external_df = self.spark.read.option("multiLine", "true").json(external_files[0])
                
                return external_df
            else:  # CSV
                external_glob = f"{bronze_path}/*external*.csv"
                
                if bronze_path.startswith("s3://"):
                    import boto3
                    s3 = boto3.client('s3')
                    bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                    prefix = prefix.rstrip('/') + '/'
                    
                    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                    csv_files = []
                    if 'Contents' in response:
                        for obj in response['Contents']:
                            key = obj['Key']
                            if key.endswith('.csv') and 'external' in key:
                                csv_files.append(f"s3://{bucket}/{key}")
                    
                    if not csv_files:
                        logger.warning(f"No external CSV files found in {bronze_path}")
                        return self.spark.createDataFrame([], StructType([]))
                        
                    external_df = self.spark.read.option("header", "true").csv(csv_files[0])
                else:
                    external_files = glob.glob(external_glob)
                    if not external_files:
                        logger.warning(f"No external dataset files found matching pattern: {external_glob}")
                        return self.spark.createDataFrame([], StructType([]))
                    external_df = self.spark.read.option("header", "true").csv(external_files[0])
                
                return external_df
                
        except Exception as e:
            logger.error(f"❌ Failed to load external dataset: {e}")
            return self.spark.createDataFrame([], StructType([]))
    
    def _load_batch_data(self, bronze_path: str, customer_ids: List[str]) -> Dict[str, DataFrame]:
        """Load data for a specific batch of customers."""
        logger.info(f"Loading batch data for {len(customer_ids)} customers")
        
        try:
            if self.input_format == 'json':
                return self._load_batch_data_json(bronze_path, customer_ids)
            else:  # CSV
                return self._load_batch_data_csv(bronze_path, customer_ids)
        except Exception as e:
            logger.error(f"❌ Failed to load batch data: {e}")
            return {}
    
    def _load_batch_data_json(self, bronze_path: str, customer_ids: List[str]) -> Dict[str, DataFrame]:
        """Load JSON data for a specific batch of customers."""
        datasets = {}
        
        try:
            # Load main collections dataset
            json_glob = f"{bronze_path}/collections_dataset*.json"
            
            if bronze_path.startswith("s3://"):
                raw_df = self.spark.read.option("multiLine", "true").json(json_glob)
            else:
                actual_files = glob.glob(json_glob)
                if not actual_files:
                    raise FileNotFoundError(f"No files found matching pattern: {json_glob}")
                collections_file = actual_files[0]
                raw_df = self.spark.read.option("multiLine", "true").json(collections_file)
            
            # Filter to only include customers in this batch
            raw_df = raw_df.filter(col("customer_id").isin(customer_ids))
            
            # Main collections data (drop nested columns)
            nested_cols = ["invoice_payment_transactions", "utility_consumption_data"]
            collections_df = raw_df
            for col_name in nested_cols:
                if col_name in collections_df.columns:
                    collections_df = collections_df.drop(col_name)
            datasets['collections'] = collections_df
            
            # Extract transactions from nested array
            if "invoice_payment_transactions" in raw_df.columns:
                transactions_df = raw_df.select(
                    col("customer_id").alias("parent_customer_id"),
                    F.explode("invoice_payment_transactions").alias("transaction")
                ).select("parent_customer_id", "transaction.*")
                
                if "customer_id" not in transactions_df.columns:
                    transactions_df = transactions_df.withColumn("customer_id", col("parent_customer_id"))
                
                transactions_df = transactions_df.drop("parent_customer_id")
                datasets['transactions'] = transactions_df
            else:
                datasets['transactions'] = self.spark.createDataFrame([], StructType([]))
            
            # Extract utility data from nested array
            if "utility_consumption_data" in raw_df.columns:
                utility_df = raw_df.select(
                    col("customer_id").alias("parent_customer_id"),
                    F.explode("utility_consumption_data").alias("utility")
                ).select("parent_customer_id", "utility.*")
                
                if "customer_id" not in utility_df.columns:
                    utility_df = utility_df.withColumn("customer_id", col("parent_customer_id"))
                
                utility_df = utility_df.drop("parent_customer_id")
                datasets['utility'] = utility_df
            else:
                datasets['utility'] = self.spark.createDataFrame([], StructType([]))
            
            return datasets
            
        except Exception as e:
            logger.error(f"❌ Failed to load JSON batch data: {e}")
            return {}
    
    def _load_batch_data_csv(self, bronze_path: str, customer_ids: List[str]) -> Dict[str, DataFrame]:
        """Load CSV data for a specific batch of customers."""
        datasets = {}
        
        try:
            csv_patterns = {
                'collections': f"{bronze_path}/*customers*.csv",
                'transactions': f"{bronze_path}/*transactions*.csv",
                'utility': f"{bronze_path}/*utility*.csv"
            }
            
            for dataset_type, pattern in csv_patterns.items():
                try:
                    if bronze_path.startswith("s3://"):
                        import boto3
                        s3 = boto3.client('s3')
                        bucket, prefix = bronze_path.replace('s3://', '').split('/', 1)
                        prefix = prefix.rstrip('/') + '/'
                        
                        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                        csv_files = []
                        if 'Contents' in response:
                            for obj in response['Contents']:
                                key = obj['Key']
                                if key.endswith('.csv'):
                                    if dataset_type == 'collections' and 'customers' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                                    elif dataset_type == 'transactions' and 'transactions' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                                    elif dataset_type == 'utility' and 'utility' in key:
                                        csv_files.append(f"s3://{bucket}/{key}")
                        
                        if csv_files:
                            df = self.spark.read.option("header", "true").csv(csv_files[0])
                            # Filter to only include customers in this batch
                            if "customer_id" in df.columns:
                                df = df.filter(col("customer_id").isin(customer_ids))
                            datasets[dataset_type] = df
                        else:
                            datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
                    else:
                        csv_files = glob.glob(pattern)
                        if csv_files:
                            df = self.spark.read.option("header", "true").csv(csv_files[0])
                            # Filter to only include customers in this batch
                            if "customer_id" in df.columns:
                                df = df.filter(col("customer_id").isin(customer_ids))
                            datasets[dataset_type] = df
                        else:
                            datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
                            
                except Exception as e:
                    logger.warning(f"Failed to load {dataset_type} CSV for batch: {e}")
                    datasets[dataset_type] = self.spark.createDataFrame([], StructType([]))
            
            return datasets
            
        except Exception as e:
            logger.error(f"❌ Failed to load CSV batch data: {e}")
            return {}
    
    def _write_batch_csv_data(self, batch_data: Dict[str, DataFrame], silver_path: str, batch_suffix: str) -> None:
        """Write CSV data for a specific batch."""
        logger.info(f"Writing CSV batch data with suffix {batch_suffix}")
        
        for dataset_type, df in batch_data.items():
            if df.count() > 0:
                filename = self.get_timestamped_filename(dataset_type, 'csv', batch_suffix)
                output_path = f"{silver_path}/{filename}"
                self._write_single_csv_file(df, output_path, silver_path)
                logger.info(f"✅ Wrote {dataset_type} CSV batch with {df.count()} rows")
    
    def _write_batch_json_data(self, batch_data: Dict[str, DataFrame], silver_path: str, batch_suffix: str) -> None:
        """Write JSON data for a specific batch."""
        logger.info(f"Writing JSON batch data with suffix {batch_suffix}")
        
        try:
            # Write collections data
            collections_df = batch_data.get('collections', self.spark.createDataFrame([], StructType([])))
            if collections_df.count() > 0:
                collections_filename = self.get_timestamped_filename('collections', 'json', batch_suffix)
                collections_output_path = f"{silver_path}/{collections_filename}"
                self._write_single_json_file(collections_df, collections_output_path, silver_path)
                logger.info(f"✅ Wrote collections JSON batch with {collections_df.count()} rows")
            
            # Write transactions data
            transactions_df = batch_data.get('transactions', self.spark.createDataFrame([], StructType([])))
            if transactions_df.count() > 0:
                transactions_filename = self.get_timestamped_filename('transactions', 'json', batch_suffix)
                transactions_output_path = f"{silver_path}/{transactions_filename}"
                self._write_single_json_file(transactions_df, transactions_output_path, silver_path)
                logger.info(f"✅ Wrote transactions JSON batch with {transactions_df.count()} rows")
            
            # Write utility data
            utility_df = batch_data.get('utility', self.spark.createDataFrame([], StructType([])))
            if utility_df.count() > 0:
                utility_filename = self.get_timestamped_filename('utility', 'json', batch_suffix)
                utility_output_path = f"{silver_path}/{utility_filename}"
                self._write_single_json_file(utility_df, utility_output_path, silver_path)
                logger.info(f"✅ Wrote utility JSON batch with {utility_df.count()} rows")
                
        except Exception as e:
            logger.error(f"❌ Failed to write JSON batch data: {e}")
            raise

def get_or_create_spark_session(app_name: str = "DataCollector-Transform") -> SparkSession:
    """Get or create a Spark session with optimized configuration."""
    import os
    
    is_glue = "AWS_GLUE" in os.environ or "GLUE_JOB_NAME" in os.environ
    logger.info(f"Spark session created for {'AWS Glue' if is_glue else 'Local'} environment")
    
    # Set Java home if needed
    if "JAVA_HOME" not in os.environ:
        java_paths = [
            "/usr/lib/jvm/java-17-openjdk-amd64",
            "/usr/lib/jvm/java-11-openjdk-amd64", 
            "/usr/lib/jvm/default-java"
        ]
        for java_path in java_paths:
            if os.path.exists(java_path):
                os.environ["JAVA_HOME"] = java_path
                break
    
    # Optimized Spark configuration for speed
    spark_builder = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.warehouse.dir", "file:///tmp/spark-warehouse")
    
    if not is_glue:
        spark_builder = spark_builder \
            .master("local[8]") \
            .config("spark.driver.memory", "8g") \
            .config("spark.executor.memory", "8g") \
            .config("spark.driver.maxResultSize", "4g") \
            .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    
    spark = spark_builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    
    # Suppress verbose logging
    import logging
    logging.getLogger("org.apache.spark").setLevel(logging.ERROR)
    
    return spark


def main():
    parser = argparse.ArgumentParser(description="Data Collector Transform")
    parser.add_argument("--bronze_path", required=True, help="Bronze data path (file:// or s3://)")
    parser.add_argument("--silver_path", required=True, help="Silver data output path (file:// or s3://)")
    parser.add_argument("--rulebook", required=True, help="Path to rulebook.yaml (file:// or s3://)")
    args = parser.parse_args()

    spark = get_or_create_spark_session()
    logger.info("✅ Spark session created")
    
    try:
        # Generate timestamp for standalone execution
        from datetime import datetime
        job_timestamp = datetime.now().strftime('%Y%m%d_%H%M')
        logger.info(f"🕐 Generated timestamp for standalone execution: {job_timestamp}")
        
        transformer = SparkDataCollectorTransform(spark, args.rulebook, job_timestamp)
        transformer.process_all_datasets(args.bronze_path, args.silver_path)
        logger.info("✅ Transform pipeline completed successfully")
    except Exception as e:
        logger.error(f"❌ Transform pipeline failed: {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
