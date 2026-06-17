# Using a highly stable, modern Airflow version with Python 3.12
FROM apache/airflow:3.2.2-python3.12

# Switch to root to ensure we can copy files cleanly
USER root

# Copy the requirements file into the container
COPY requirements.txt /
RUN chown airflow:0 /requirements.txt

# Switch back to the airflow user to install packages safely
USER airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt