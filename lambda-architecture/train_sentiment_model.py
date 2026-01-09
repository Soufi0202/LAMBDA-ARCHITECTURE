#!/usr/bin/env python3
"""
Sentiment Analysis Model Training
Lambda Architecture - Project 8

This script trains multiple ML models on the sentiment dataset
and saves the best performing model for deployment.

Usage:
    python3 train_sentiment_model.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, regexp_replace, trim, length, when
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF, StringIndexer
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
import os
import time

def create_spark_session():
    """Create and configure Spark session"""
    print("🚀 Creating Spark session...")
    
    spark = SparkSession.builder \
        .appName("Sentiment Analysis Training") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    print("✅ Spark session created!\n")
    return spark

def load_data(spark, data_path):
    """Load sentiment dataset"""
    print(f"📂 Loading data from: {data_path}")
    
    # Try different common column name patterns
    try:
        # First, try to read and infer schema
        df = spark.read.csv(data_path, header=True, inferSchema=True)
        
        print(f"✅ Data loaded successfully!")
        print(f"   Rows: {df.count()}")
        print(f"   Columns: {df.columns}")
        print("\n📊 Sample data:")
        df.show(5, truncate=50)
        
        return df
    except Exception as e:
        print(f"❌ Error loading data: {e}")
        return None

def preprocess_data(df):
    """Clean and preprocess the data"""
    print("\n🧹 Preprocessing data...")
    
    # Get column names
    columns = df.columns
    print(f"   Available columns: {columns}")
    
    # Identify text and label columns
    # Common patterns: (text, sentiment), (sentence, label), etc.
    text_col = None
    label_col = None
    
    for col_name in columns:
        col_lower = col_name.lower()
        if any(word in col_lower for word in ['text', 'sentence', 'comment', 'review']):
            text_col = col_name
        if any(word in col_lower for word in ['sentiment', 'label', 'class']):
            label_col = col_name
    
    if not text_col:
        text_col = columns[0]  # Assume first column is text
    if not label_col:
        label_col = columns[1]  # Assume second column is label
    
    print(f"   Using text column: '{text_col}'")
    print(f"   Using label column: '{label_col}'")
    
    # Rename columns for consistency
    df = df.withColumnRenamed(text_col, "text") \
           .withColumnRenamed(label_col, "sentiment")
    
    # Remove rows with null values
    df = df.filter(col("text").isNotNull() & col("sentiment").isNotNull())
    
    # Clean text
    df = df.withColumn("text_clean", 
                       lower(regexp_replace(col("text"), "[^a-zA-Z\\s]", "")))
    
    # Remove very short texts (less than 3 characters)
    df = df.filter(length(col("text_clean")) > 3)
    
    print(f"✅ Data preprocessed!")
    print(f"   Final row count: {df.count()}")
    
    # Show sentiment distribution
    print("\n📊 Sentiment distribution:")
    df.groupBy("sentiment").count().orderBy("sentiment").show()
    
    return df

def build_pipeline(model_type="logistic"):
    """Build ML pipeline with specified model"""
    
    # Text processing stages
    tokenizer = Tokenizer(inputCol="text_clean", outputCol="words")
    remover = StopWordsRemover(inputCol="words", outputCol="filtered_words")
    hashingTF = HashingTF(inputCol="filtered_words", outputCol="raw_features", numFeatures=10000)
    idf = IDF(inputCol="raw_features", outputCol="features")
    label_indexer = StringIndexer(inputCol="sentiment", outputCol="label")
    
    # Choose model
    if model_type == "logistic":
        model = LogisticRegression(featuresCol="features", labelCol="label", maxIter=20)
        model_name = "Logistic Regression"
    elif model_type == "random_forest":
        model = RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=50)
        model_name = "Random Forest"
    elif model_type == "naive_bayes":
        model = NaiveBayes(featuresCol="features", labelCol="label")
        model_name = "Naive Bayes"
    else:
        raise ValueError(f"Unknown model type: {model_type}")
    
    # Create pipeline
    pipeline = Pipeline(stages=[tokenizer, remover, hashingTF, idf, label_indexer, model])
    
    return pipeline, model_name

def train_and_evaluate(pipeline, train_data, test_data, model_name):
    """Train model and evaluate performance"""
    print(f"\n🎓 Training {model_name}...")
    start_time = time.time()
    
    # Train model
    model = pipeline.fit(train_data)
    training_time = time.time() - start_time
    
    # Make predictions
    predictions = model.transform(test_data)
    
    # Evaluate
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label", 
        predictionCol="prediction", 
        metricName="accuracy"
    )
    accuracy = evaluator.evaluate(predictions)
    
    # Calculate other metrics
    evaluator_f1 = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="f1"
    )
    f1_score = evaluator_f1.evaluate(predictions)
    
    print(f"✅ {model_name} Results:")
    print(f"   Training time: {training_time:.2f} seconds")
    print(f"   Accuracy: {accuracy:.4f} ({accuracy*100:.2f}%)")
    print(f"   F1 Score: {f1_score:.4f}")
    
    return model, accuracy, f1_score, training_time

def save_model(model, model_path):
    """Save the trained model"""
    print(f"\n💾 Saving model to: {model_path}")
    try:
        # Remove existing model if present
        import shutil
        if os.path.exists(model_path):
            shutil.rmtree(model_path)
        
        model.write().overwrite().save(model_path)
        print(f"✅ Model saved successfully!")
    except Exception as e:
        print(f"❌ Error saving model: {e}")

def main():
    """Main training pipeline"""
    print("="*60)
    print("🧠 SENTIMENT ANALYSIS MODEL TRAINING")
    print("="*60)
    
    # Configuration
    data_path = "spark-data/sentiment/*.csv"
    model_output_dir = "spark-data/models"
    
    # Create output directory
    os.makedirs(model_output_dir, exist_ok=True)
    
    # Create Spark session
    spark = create_spark_session()
    
    # Load data
    df = load_data(spark, data_path)
    if df is None:
        print("❌ Failed to load data. Exiting.")
        return
    
    # Preprocess data
    df = preprocess_data(df)
    
    # Split data
    print("\n✂️ Splitting data (80% train, 20% test)...")
    train_data, test_data = df.randomSplit([0.8, 0.2], seed=42)
    print(f"   Training set: {train_data.count()} rows")
    print(f"   Test set: {test_data.count()} rows")
    
    # Train multiple models
    models_to_train = [
        ("logistic", "Logistic Regression"),
        ("random_forest", "Random Forest"),
        ("naive_bayes", "Naive Bayes")
    ]
    
    results = []
    trained_models = []
    
    print("\n" + "="*60)
    print("🏋️ TRAINING MULTIPLE MODELS")
    print("="*60)
    
    for model_type, _ in models_to_train:
        pipeline, model_name = build_pipeline(model_type)
        model, accuracy, f1, train_time = train_and_evaluate(
            pipeline, train_data, test_data, model_name
        )
        results.append({
            'name': model_name,
            'type': model_type,
            'accuracy': accuracy,
            'f1': f1,
            'time': train_time
        })
        trained_models.append((model, model_name, model_type))
    
    # Compare models
    print("\n" + "="*60)
    print("📊 MODEL COMPARISON")
    print("="*60)
    
    print(f"\n{'Model':<20} {'Accuracy':<12} {'F1 Score':<12} {'Time (s)':<10}")
    print("-" * 60)
    for result in results:
        print(f"{result['name']:<20} {result['accuracy']:.4f}      {result['f1']:.4f}      {result['time']:.2f}")
    
    # Select best model
    best_result = max(results, key=lambda x: x['f1'])
    best_model = next(m for m, name, mtype in trained_models if name == best_result['name'])
    
    print(f"\n🏆 BEST MODEL: {best_result['name']}")
    print(f"   Accuracy: {best_result['accuracy']:.4f}")
    print(f"   F1 Score: {best_result['f1']:.4f}")
    
    # Save best model
    model_path = f"{model_output_dir}/sentiment_model_best"
    save_model(best_model, model_path)
    
    # Save model metadata
    metadata = {
        'model_name': best_result['name'],
        'model_type': best_result['type'],
        'accuracy': best_result['accuracy'],
        'f1_score': best_result['f1'],
        'training_time': best_result['time'],
        'training_date': time.strftime('%Y-%m-%d %H:%M:%S')
    }
    
    import json
    metadata_path = f"{model_output_dir}/model_metadata.json"
    with open(metadata_path, 'w') as f:
        json.dump(metadata, f, indent=2)
    print(f"✅ Model metadata saved to: {metadata_path}")
    
    print("\n" + "="*60)
    print("✅ TRAINING COMPLETE!")
    print("="*60)
    print(f"\n📁 Model saved to: {model_path}")
    print(f"📄 Metadata saved to: {metadata_path}")
    print("\n🚀 Next step: Use this model in Spark Streaming for real-time inference!")
    
    # Stop Spark
    spark.stop()

if __name__ == "__main__":
    main()
