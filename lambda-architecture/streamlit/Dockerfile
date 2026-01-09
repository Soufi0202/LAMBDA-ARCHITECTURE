FROM python:3.10-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Install Python packages
RUN pip install --no-cache-dir \
    streamlit==1.28.0 \
    pandas==2.1.0 \
    numpy==1.24.3 \
    plotly==5.17.0 \
    pyspark==3.5.0 \
    kafka-python==2.0.2 \
    requests==2.31.0 \
    scikit-learn==1.3.0 \
    joblib==1.3.2

# Copy application files
COPY . /app

# Expose Streamlit port
EXPOSE 8501

# Run Streamlit
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]