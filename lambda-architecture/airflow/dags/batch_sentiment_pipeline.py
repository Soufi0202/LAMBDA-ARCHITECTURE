"""
Batch Sentiment Analysis Pipeline - Airflow DAG
Lambda Architecture - Project 8

This DAG:
1. Reads data from Kafka topics (youtube-data, nyt-data)
2. Processes and cleans the data
3. Stores raw data in Hive (Avro format)
4. Applies sentiment analysis model
5. Creates Parquet batch views
6. Stores sentiment results
7. Retrains sentiment model periodically on accumulated data

Schedule: Runs every hour (sentiment tasks)
Model Retraining: Runs daily
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta
import json
import logging
import os

# Default arguments
default_args = {
    'owner': 'soufiane_sami',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
dag = DAG(
    'batch_sentiment_pipeline',
    default_args=default_args,
    description='Lambda Architecture Batch Layer - Sentiment Analysis',
    schedule_interval='@hourly',  # Run every hour
    catchup=False,
    tags=['lambda', 'batch', 'sentiment'],
)

# ========================================
# Task 1: Check Kafka Topics
# ========================================

def check_kafka_topics(**context):
    """Verify Kafka topics have data"""
    from kafka import KafkaConsumer
    import logging
    
    logger = logging.getLogger(__name__)
    
    topics = ['youtube-data', 'nyt-data']
    broker = 'kafka:9092'
    
    results = {}
    
    for topic in topics:
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=[broker],
                auto_offset_reset='latest',
                consumer_timeout_ms=5000,
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            # Get partition info
            partitions = consumer.partitions_for_topic(topic)
            logger.info(f"Topic {topic}: {len(partitions)} partitions")
            
            results[topic] = {
                'status': 'available',
                'partitions': len(partitions) if partitions else 0
            }
            
            consumer.close()
            
        except Exception as e:
            logger.error(f"Error checking topic {topic}: {e}")
            results[topic] = {
                'status': 'error',
                'error': str(e)
            }
    
    # Push results to XCom
    context['task_instance'].xcom_push(key='kafka_status', value=results)
    
    logger.info(f"Kafka topics status: {results}")
    return results

check_kafka_task = PythonOperator(
    task_id='check_kafka_topics',
    python_callable=check_kafka_topics,
    dag=dag,
)

# ========================================
# Task 2: Consume from Kafka & Write to Hive
# ========================================

def process_kafka_to_hive(**context):
    """
    Consume messages from Kafka and write to Hive
    This is a simplified version - in production, use Spark Structured Streaming
    """
    from kafka import KafkaConsumer
    import logging
    import uuid
    from datetime import datetime
    
    logger = logging.getLogger(__name__)
    
    # Configuration
    broker = 'kafka:9092'
    batch_id = str(uuid.uuid4())
    batch_start = datetime.now()
    
    topics_config = {
        'youtube-data': 'youtube_raw',
        'nyt-data': 'nyt_raw'
    }
    
    total_processed = 0
    total_failed = 0
    
    for topic, table in topics_config.items():
        try:
            logger.info(f"Processing topic: {topic} → table: {table}")
            
            # Create consumer
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=[broker],
                auto_offset_reset='latest',
                consumer_timeout_ms=30000,  # 30 seconds timeout
                max_poll_records=100,
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            messages = []
            for message in consumer:
                try:
                    data = message.value
                    messages.append(data)
                    
                    if len(messages) >= 50:  # Batch write every 50 messages
                        break
                        
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    total_failed += 1
            
            consumer.close()
            
            if messages:
                logger.info(f"Collected {len(messages)} messages from {topic}")
                total_processed += len(messages)
                
                # TODO: Write to Hive using PySpark or Hive JDBC
                # For now, just log the data
                logger.info(f"Sample message: {messages[0]}")
            else:
                logger.info(f"No new messages in topic: {topic}")
                
        except Exception as e:
            logger.error(f"Error processing topic {topic}: {e}")
            total_failed += 1
    
    # Log batch processing
    batch_end = datetime.now()
    processing_time = (batch_end - batch_start).total_seconds()
    
    result = {
        'batch_id': batch_id,
        'start_time': batch_start.isoformat(),
        'end_time': batch_end.isoformat(),
        'processing_time_seconds': processing_time,
        'records_processed': total_processed,
        'records_failed': total_failed,
        'status': 'SUCCESS' if total_failed == 0 else 'PARTIAL'
    }
    
    logger.info(f"Batch processing complete: {result}")
    
    # Push results to XCom
    context['task_instance'].xcom_push(key='batch_result', value=result)
    
    return result

kafka_to_hive_task = PythonOperator(
    task_id='process_kafka_to_hive',
    python_callable=process_kafka_to_hive,
    dag=dag,
)

# ========================================
# Task 3: Apply Sentiment Analysis
# ========================================

def apply_sentiment_analysis(**context):
    """
    Apply sentiment model to processed data
    """
    import logging
    import joblib
    import pandas as pd
    
    logger = logging.getLogger(__name__)
    
    try:
        # Load trained model (would need to be accessible)
        # model = joblib.load('/opt/spark-apps/models/sentiment_model_improved.pkl')
        # vectorizer = joblib.load('/opt/spark-apps/models/vectorizer_improved.pkl')
        
        logger.info("Sentiment analysis task placeholder")
        logger.info("In production: Apply ML model to batch data")
        
        # TODO: 
        # 1. Read data from Hive processed tables
        # 2. Apply sentiment model
        # 3. Write results to sentiment_results table
        
        result = {
            'status': 'completed',
            'records_analyzed': 0,
            'message': 'Placeholder - implement in Phase 5'
        }
        
        return result
        
    except Exception as e:
        logger.error(f"Error in sentiment analysis: {e}")
        raise

sentiment_task = PythonOperator(
    task_id='apply_sentiment_analysis',
    python_callable=apply_sentiment_analysis,
    dag=dag,
)

# ========================================
# Task 4: Create Daily Summary
# ========================================

def create_daily_summary(**context):
    """
    Aggregate sentiment results into daily summary
    """
    import logging
    from datetime import datetime
    
    logger = logging.getLogger(__name__)
    
    try:
        execution_date = context['execution_date']
        logger.info(f"Creating daily summary for: {execution_date}")
        
        # TODO: Query sentiment_results and aggregate
        # INSERT INTO daily_sentiment_summary ...
        
        logger.info("Daily summary task placeholder")
        
        return {'status': 'completed'}
        
    except Exception as e:
        logger.error(f"Error creating summary: {e}")
        raise

summary_task = PythonOperator(
    task_id='create_daily_summary',
    python_callable=create_daily_summary,
    dag=dag,
)

# ========================================
# Task 5: Cleanup Old Data (Optional)
# ========================================

def cleanup_old_data(**context):
    """
    Clean up data older than 30 days from processed tables
    """
    import logging
    from datetime import datetime, timedelta

    logger = logging.getLogger(__name__)

    try:
        cutoff_date = datetime.now() - timedelta(days=30)
        logger.info(f"Cleanup data older than: {cutoff_date}")

        # TODO: DELETE FROM tables WHERE processing_date < cutoff_date

        logger.info("Cleanup task placeholder")

        return {'status': 'completed'}

    except Exception as e:
        logger.error(f"Error in cleanup: {e}")
        raise

cleanup_task = PythonOperator(
    task_id='cleanup_old_data',
    python_callable=cleanup_old_data,
    dag=dag,
)

# ========================================
# Task 6: Retrain Sentiment Model (Dynamic Model Update)
# ========================================

def retrain_sentiment_model(**context):
    """
    Retrain the sentiment model on accumulated data.
    This ensures the model stays up-to-date with new patterns in the data.

    The model is retrained periodically and versioned with timestamps
    so that downstream components (Spark Streaming, Streamlit) can
    automatically reload the latest model.
    """
    import logging
    import joblib
    import json
    import os
    from datetime import datetime
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.model_selection import train_test_split
    from sklearn.metrics import accuracy_score, f1_score
    import pandas as pd

    logger = logging.getLogger(__name__)

    # Configuration
    MODEL_DIR = '/opt/spark-data/models'
    TRAINING_DATA_DIR = '/opt/spark-data/sentiment'

    try:
        logger.info("=" * 60)
        logger.info("STARTING MODEL RETRAINING PIPELINE")
        logger.info("=" * 60)

        # Step 1: Load training data
        logger.info("Step 1: Loading training data...")

        # Load base sentiment dataset
        training_files = []
        for f in os.listdir(TRAINING_DATA_DIR):
            if f.endswith('.csv'):
                training_files.append(os.path.join(TRAINING_DATA_DIR, f))

        if not training_files:
            logger.warning("No training data found. Skipping retraining.")
            return {'status': 'skipped', 'reason': 'no_training_data'}

        # Combine all training data
        dfs = []
        for file_path in training_files:
            try:
                df = pd.read_csv(file_path)
                dfs.append(df)
                logger.info(f"  Loaded {len(df)} rows from {file_path}")
            except Exception as e:
                logger.warning(f"  Could not load {file_path}: {e}")

        if not dfs:
            logger.warning("No valid training data loaded. Skipping retraining.")
            return {'status': 'skipped', 'reason': 'no_valid_data'}

        combined_df = pd.concat(dfs, ignore_index=True)
        logger.info(f"  Total training samples: {len(combined_df)}")

        # Step 2: Prepare data
        logger.info("Step 2: Preparing data...")

        # Identify text and label columns
        columns = combined_df.columns.str.lower().tolist()
        text_col = None
        label_col = None

        for i, col in enumerate(combined_df.columns):
            col_lower = col.lower()
            if any(word in col_lower for word in ['text', 'sentence', 'comment', 'review']):
                text_col = col
            if any(word in col_lower for word in ['sentiment', 'label', 'class']):
                label_col = col

        if text_col is None:
            text_col = combined_df.columns[0]
        if label_col is None:
            label_col = combined_df.columns[1]

        logger.info(f"  Using text column: {text_col}")
        logger.info(f"  Using label column: {label_col}")

        # Clean data
        combined_df = combined_df.dropna(subset=[text_col, label_col])
        X = combined_df[text_col].astype(str)
        y = combined_df[label_col].astype(str)

        # Step 3: Split data
        logger.info("Step 3: Splitting data (80/20)...")
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42, stratify=y
        )
        logger.info(f"  Training samples: {len(X_train)}")
        logger.info(f"  Test samples: {len(X_test)}")

        # Step 4: Train model
        logger.info("Step 4: Training model...")

        # Create TF-IDF vectorizer with n-grams
        vectorizer = TfidfVectorizer(
            max_features=10000,
            ngram_range=(1, 2),
            stop_words='english',
            min_df=2,
            max_df=0.95
        )

        X_train_tfidf = vectorizer.fit_transform(X_train)
        X_test_tfidf = vectorizer.transform(X_test)

        # Train Logistic Regression
        model = LogisticRegression(
            max_iter=1000,
            C=1.0,
            class_weight='balanced',
            random_state=42
        )
        model.fit(X_train_tfidf, y_train)

        # Step 5: Evaluate model
        logger.info("Step 5: Evaluating model...")
        y_pred = model.predict(X_test_tfidf)
        accuracy = accuracy_score(y_test, y_pred)
        f1 = f1_score(y_test, y_pred, average='weighted')

        logger.info(f"  Accuracy: {accuracy:.4f}")
        logger.info(f"  F1 Score: {f1:.4f}")

        # Step 6: Save model with version
        logger.info("Step 6: Saving model with version...")

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

        # Save versioned model
        model_path = os.path.join(MODEL_DIR, f'sentiment_model_{timestamp}.pkl')
        vectorizer_path = os.path.join(MODEL_DIR, f'vectorizer_{timestamp}.pkl')

        joblib.dump(model, model_path)
        joblib.dump(vectorizer, vectorizer_path)

        # Also save as 'latest' for easy access by other components
        latest_model_path = os.path.join(MODEL_DIR, 'sentiment_model_latest.pkl')
        latest_vectorizer_path = os.path.join(MODEL_DIR, 'vectorizer_latest.pkl')

        joblib.dump(model, latest_model_path)
        joblib.dump(vectorizer, latest_vectorizer_path)

        # Save metadata
        metadata = {
            'version': timestamp,
            'model_path': model_path,
            'vectorizer_path': vectorizer_path,
            'accuracy': float(accuracy),
            'f1_score': float(f1),
            'training_samples': len(X_train),
            'test_samples': len(X_test),
            'features': vectorizer.max_features,
            'trained_at': datetime.now().isoformat(),
            'classes': list(model.classes_)
        }

        metadata_path = os.path.join(MODEL_DIR, 'model_metadata_latest.json')
        with open(metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)

        # Also save versioned metadata
        versioned_metadata_path = os.path.join(MODEL_DIR, f'model_metadata_{timestamp}.json')
        with open(versioned_metadata_path, 'w') as f:
            json.dump(metadata, f, indent=2)

        logger.info(f"  Model saved: {model_path}")
        logger.info(f"  Vectorizer saved: {vectorizer_path}")
        logger.info(f"  Latest model updated: {latest_model_path}")
        logger.info(f"  Metadata saved: {metadata_path}")

        logger.info("=" * 60)
        logger.info("MODEL RETRAINING COMPLETE!")
        logger.info("=" * 60)

        # Push results to XCom for downstream tasks
        context['task_instance'].xcom_push(key='model_version', value=timestamp)
        context['task_instance'].xcom_push(key='model_accuracy', value=accuracy)
        context['task_instance'].xcom_push(key='model_f1', value=f1)

        return {
            'status': 'success',
            'version': timestamp,
            'accuracy': accuracy,
            'f1_score': f1,
            'model_path': latest_model_path
        }

    except Exception as e:
        logger.error(f"Error in model retraining: {e}")
        import traceback
        logger.error(traceback.format_exc())
        raise

retrain_model_task = PythonOperator(
    task_id='retrain_sentiment_model',
    python_callable=retrain_sentiment_model,
    dag=dag,
)

# ========================================
# Task Dependencies
# ========================================

# Define task flow:
# 1. Main pipeline: check kafka -> process data -> apply sentiment -> summary -> cleanup
# 2. Model retraining runs after data processing (can run in parallel with sentiment task)
#
# Flow diagram:
#                                    ┌─> sentiment_task ─> summary_task ─> cleanup_task
# check_kafka ─> kafka_to_hive ─────┤
#                                    └─> retrain_model_task (runs daily based on data availability)

check_kafka_task >> kafka_to_hive_task >> sentiment_task >> summary_task >> cleanup_task

# Retraining task runs after data is processed (in parallel with sentiment analysis)
# This ensures new data is available for retraining
kafka_to_hive_task >> retrain_model_task
