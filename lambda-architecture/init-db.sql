-- Create Airflow database
CREATE DATABASE airflow;
CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;

-- Create Atlas database (if needed)
CREATE DATABASE atlas;
GRANT ALL PRIVILEGES ON DATABASE atlas TO hive;