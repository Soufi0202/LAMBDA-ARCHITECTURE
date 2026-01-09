"""
Spark Streaming - Real-Time Sentiment Analysis
Lambda Architecture - Speed Layer

This application:
1. Reads streaming data from Kafka (youtube-data, nyt-data)
2. Applies trained sentiment model (dynamically loaded from batch layer)
3. Outputs real-time predictions
4. Automatically reloads model when a new version is available
5. Demonstrates the Speed Layer of Lambda Architecture
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf, current_timestamp, explode, lit
from pyspark.sql.types import StructType, StructField, StringType, FloatType, ArrayType
import json
import os
import threading
import time

# Initialize Spark Session with Kafka support
def create_spark_session():
    """Create Spark session with necessary configurations"""
    
    spark = SparkSession.builder \
        .appName("RealTimeSentimentAnalysis") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 60)
    print("⚡ SPARK STREAMING - REAL-TIME SENTIMENT ANALYSIS")
    print("=" * 60)
    print(f"Spark Version: {spark.version}")
    print(f"Application ID: {spark.sparkContext.applicationId}")
    print("=" * 60)
    print()
    
    return spark

# ========================================
# Dynamic Model Loading with Auto-Reload
# ========================================

# Global model state (shared across streaming batches)
class SentimentModelManager:
    """
    Manages the sentiment model with automatic reloading.
    Checks for new model versions periodically and reloads when available.
    """

    def __init__(self, model_dir='/opt/spark-data/models'):
        self.model_dir = model_dir
        self.model = None
        self.vectorizer = None
        self.current_version = None
        self.last_check_time = 0
        self.check_interval = 60  # Check for new model every 60 seconds
        self._lock = threading.Lock()

    def _get_latest_version(self):
        """Get the latest model version from metadata"""
        metadata_path = os.path.join(self.model_dir, 'model_metadata_latest.json')
        try:
            if os.path.exists(metadata_path):
                with open(metadata_path, 'r') as f:
                    metadata = json.load(f)
                return metadata.get('version'), metadata
        except Exception as e:
            print(f"⚠️ Could not read model metadata: {e}")
        return None, None

    def _load_model(self):
        """Load the trained model and vectorizer"""
        import joblib

        model_path = os.path.join(self.model_dir, 'sentiment_model_latest.pkl')
        vectorizer_path = os.path.join(self.model_dir, 'vectorizer_latest.pkl')

        # Also check for improved/sklearn versions as fallback
        if not os.path.exists(model_path):
            model_path = os.path.join(self.model_dir, 'sentiment_model_improved.pkl')
            vectorizer_path = os.path.join(self.model_dir, 'vectorizer_improved.pkl')

        if not os.path.exists(model_path):
            model_path = os.path.join(self.model_dir, 'sentiment_model_sklearn.pkl')
            vectorizer_path = os.path.join(self.model_dir, 'vectorizer.pkl')

        if os.path.exists(model_path) and os.path.exists(vectorizer_path):
            self.model = joblib.load(model_path)
            self.vectorizer = joblib.load(vectorizer_path)
            return True
        return False

    def load_or_reload(self):
        """Load model or reload if a new version is available"""
        with self._lock:
            current_time = time.time()

            # Check if we need to look for updates
            if current_time - self.last_check_time > self.check_interval:
                self.last_check_time = current_time
                latest_version, metadata = self._get_latest_version()

                if latest_version and latest_version != self.current_version:
                    print(f"🔄 New model version detected: {latest_version}")
                    if self._load_model():
                        self.current_version = latest_version
                        if metadata:
                            print(f"   Accuracy: {metadata.get('accuracy', 'N/A'):.4f}")
                            print(f"   F1 Score: {metadata.get('f1_score', 'N/A'):.4f}")
                            print(f"   Trained at: {metadata.get('trained_at', 'N/A')}")
                        print("✅ Model reloaded successfully!")
                        return True

            # First time loading
            if self.model is None:
                if self._load_model():
                    version, metadata = self._get_latest_version()
                    self.current_version = version or 'unknown'
                    return True
                return False

            return True

    def predict(self, text):
        """Predict sentiment for given text"""
        if not text or len(text) < 3:
            return ('neutral', 0.5)

        # Ensure model is loaded
        if self.model is None or self.vectorizer is None:
            if not self.load_or_reload():
                # Fallback to simple rule-based if model not available
                return self._fallback_predict(text)

        try:
            # Transform text and predict
            text_vectorized = self.vectorizer.transform([text])
            prediction = self.model.predict(text_vectorized)[0]

            # Get prediction probability/confidence
            if hasattr(self.model, 'predict_proba'):
                proba = self.model.predict_proba(text_vectorized)[0]
                confidence = float(max(proba))
            else:
                confidence = 0.75  # Default confidence if not available

            return (str(prediction), confidence)

        except Exception as e:
            print(f"⚠️ Prediction error: {e}")
            return self._fallback_predict(text)

    def _fallback_predict(self, text):
        """Fallback rule-based prediction if ML model fails"""
        text_lower = text.lower()

        positive_words = ['good', 'great', 'excellent', 'amazing', 'wonderful',
                         'fantastic', 'best', 'love', 'perfect', 'outstanding']
        negative_words = ['bad', 'terrible', 'awful', 'horrible', 'worst',
                         'hate', 'poor', 'disappointing', 'waste']

        pos_count = sum(word in text_lower for word in positive_words)
        neg_count = sum(word in text_lower for word in negative_words)

        if pos_count > neg_count:
            return ('positive', min(0.6 + (pos_count * 0.1), 0.95))
        elif neg_count > pos_count:
            return ('negative', min(0.6 + (neg_count * 0.1), 0.95))
        return ('neutral', 0.5)


# Global model manager instance
_model_manager = None

def get_model_manager():
    """Get or create the global model manager"""
    global _model_manager
    if _model_manager is None:
        _model_manager = SentimentModelManager()
    return _model_manager


def load_sentiment_model():
    """
    Load the trained sentiment model with dynamic reloading support.
    The model is automatically reloaded when a new version is detected.
    """

    print("📦 Loading sentiment model...")

    manager = get_model_manager()

    if manager.load_or_reload():
        print(f"✅ Trained ML model loaded successfully!")
        print(f"   Model version: {manager.current_version}")
        print(f"   Model directory: {manager.model_dir}")
        print(f"   Auto-reload interval: {manager.check_interval}s")
        print()
    else:
        print("⚠️ Could not load trained model, using fallback rule-based analyzer")
        print()

    def sentiment_analyzer(text):
        """Analyze sentiment using the trained model"""
        # Trigger reload check periodically
        manager.load_or_reload()
        return manager.predict(text)

    return sentiment_analyzer

# Define schemas for incoming data
def get_schemas():
    """Define schemas for YouTube and NYT data"""
    
    # YouTube data schema - matches actual API response with items array
    youtube_item_schema = StructType([
        StructField("id", StructType([
            StructField("videoId", StringType(), True)
        ]), True),
        StructField("snippet", StructType([
            StructField("title", StringType(), True),
            StructField("channelTitle", StringType(), True),
            StructField("description", StringType(), True),
            StructField("publishedAt", StringType(), True)
        ]), True)
    ])
    
    youtube_schema = StructType([
        StructField("items", ArrayType(youtube_item_schema), True)
    ])
    
    # NYT data schema - matches actual flattened format
    nyt_schema = StructType([
        StructField("title", StringType(), True),
        StructField("abstract", StringType(), True),
        StructField("published_date", StringType(), True),
        StructField("section", StringType(), True),
        StructField("byline", StringType(), True),
        StructField("url", StringType(), True),
        StructField("source", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])
    
    return youtube_schema, nyt_schema

# Process streaming data
def process_youtube_stream(spark, sentiment_analyzer, youtube_schema):
    """Process YouTube data stream"""
    
    print("📺 Starting YouTube stream processing...")
    
    # Read from Kafka
    youtube_stream = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "youtube-data") \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Parse JSON and explode items array
    youtube_df = youtube_stream \
        .selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), youtube_schema).alias("data")) \
        .select(explode(col("data.items")).alias("item")) \
        .select(
            col("item.id.videoId").alias("video_id"),
            col("item.snippet.title").alias("title"),
            col("item.snippet.channelTitle").alias("channel_title"),
            col("item.snippet.description").alias("description"),
            col("item.snippet.publishedAt").alias("published_at")
        ) \
        .filter(col("video_id").isNotNull())
    
    # Apply sentiment analysis UDF
    @udf(returnType=StructType([
        StructField("sentiment", StringType()),
        StructField("confidence", FloatType())
    ]))
    def analyze_sentiment(text):
        if text:
            sentiment, confidence = sentiment_analyzer(text)
            return (sentiment, float(confidence))
        return ('neutral', 0.5)
    
    # Add sentiment predictions and source
    youtube_with_sentiment = youtube_df \
        .withColumn("analysis", analyze_sentiment(col("title"))) \
        .withColumn("sentiment", col("analysis.sentiment")) \
        .withColumn("confidence", col("analysis.confidence")) \
        .withColumn("source", lit("youtube")) \
        .withColumn("processing_time", current_timestamp()) \
        .select(
            "video_id",
            "title",
            "channel_title",
            "sentiment",
            "confidence",
            "source",
            "processing_time"
        )
    
    return youtube_with_sentiment

def process_nyt_stream(spark, sentiment_analyzer, nyt_schema):
    """Process NYT data stream"""
    
    print("📰 Starting NYT stream processing...")
    
    # Read from Kafka
    nyt_stream = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "nyt-data") \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Parse JSON
    nyt_df = nyt_stream \
        .selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), nyt_schema).alias("data")) \
        .select("data.*") \
        .filter(col("title").isNotNull())
    
    # Apply sentiment analysis UDF
    @udf(returnType=StructType([
        StructField("sentiment", StringType()),
        StructField("confidence", FloatType())
    ]))
    def analyze_sentiment(text):
        if text:
            sentiment, confidence = sentiment_analyzer(text)
            return (sentiment, float(confidence))
        return ('neutral', 0.5)
    
    # Add sentiment predictions
    nyt_with_sentiment = nyt_df \
        .withColumn("analysis", analyze_sentiment(col("title"))) \
        .withColumn("sentiment", col("analysis.sentiment")) \
        .withColumn("confidence", col("analysis.confidence")) \
        .withColumn("processing_time", current_timestamp()) \
        .select(
            "title",
            "section",
            "sentiment",
            "confidence",
            "source",
            "processing_time"
        )
    
    return nyt_with_sentiment

# Output streaming results
def output_to_console(df, source_name):
    """Output streaming results to console"""
    
    query = df \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime='10 seconds') \
        .start()
    
    print(f"✅ {source_name} stream started - outputting to console")
    
    return query

def output_to_file(df, source_name, path):
    """Output streaming results to files"""
    
    query = df \
        .writeStream \
        .outputMode("append") \
        .format("json") \
        .option("path", path) \
        .option("checkpointLocation", f"/tmp/checkpoint-{source_name}") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    print(f"✅ {source_name} stream started - writing to {path}")
    
    return query

# Main application
def main():
    """Main Spark Streaming application"""
    
    print("\n" + "=" * 60)
    print("🚀 STARTING REAL-TIME SENTIMENT ANALYSIS")
    print("=" * 60)
    print()
    
    # Create Spark session
    spark = create_spark_session()
    
    # Load sentiment model
    sentiment_analyzer = load_sentiment_model()
    
    # Get schemas
    youtube_schema, nyt_schema = get_schemas()
    
    print("=" * 60)
    print("📡 CONNECTING TO KAFKA STREAMS")
    print("=" * 60)
    print("Topics: youtube-data, nyt-data")
    print("Broker: kafka:9092")
    print()
    
    try:
        # Process YouTube stream
        youtube_stream = process_youtube_stream(spark, sentiment_analyzer, youtube_schema)
        
        # Process NYT stream
        nyt_stream = process_nyt_stream(spark, sentiment_analyzer, nyt_schema)
        
        print("=" * 60)
        print("⚡ SPEED LAYER ACTIVE - PROCESSING REAL-TIME DATA")
        print("=" * 60)
        print()
        
        # Output to console (for demo)
        youtube_query = output_to_console(youtube_stream, "YouTube")
        nyt_query = output_to_console(nyt_stream, "NYT")
        
        # Optional: Also save to files
        # youtube_query = output_to_file(youtube_stream, "youtube", "/opt/spark-data/streaming-output/youtube")
        # nyt_query = output_to_file(nyt_stream, "nyt", "/opt/spark-data/streaming-output/nyt")
        
        print("💡 Watching for incoming data from Kafka...")
        print("💡 Press Ctrl+C to stop")
        print()
        
        # Wait for termination
        youtube_query.awaitTermination()
        
    except KeyboardInterrupt:
        print("\n\n" + "=" * 60)
        print("🛑 STOPPING STREAMING APPLICATION")
        print("=" * 60)
        print()
        spark.stop()
        
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
        spark.stop()

if __name__ == "__main__":
    main()