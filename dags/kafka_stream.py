import json
import time
import logging
import requests
import uuid
from datetime import datetime
from airflow.decorators import dag, task
from confluent_kafka import Producer

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 6, 12, 10, 00)
}

def get_data():
    """Fetches a random user from the API."""
    res = requests.get("https://randomuser.me/api/")
    res.raise_for_status() # Throws an error if the API is down or rate-limits us
    res = res.json()
    return res['results'][0]

def format_data(res):
    """Formats the raw JSON into our target schema."""
    data = {}
    data['id'] = str(uuid.uuid4())
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    location = res['location']
    data['address'] = f"{str(location['street']['number'])} {location['street']['name']}, " \
                      f"{location['city']}, {location['state']}, {location['country']}"
    data['postal_code'] = location['postcode']
    data['email'] = res['email']
    data['username'] = res['login']['username']
    data['dob'] = res['dob']['date']
    data['registered_date'] = res['registered']['date']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']
    return data

@dag(
    dag_id='user_automation',
    default_args=default_args,
    schedule='@daily',
    catchup=False
)
def user_automation():

    @task()
    def stream_data_from_api():
        # Confluent Kafka uses a simple configuration dictionary
        conf = {'bootstrap.servers': 'broker:29092'}
        producer = Producer(conf)
        
        curr_time = time.time()
        logging.info("Starting to stream data to Kafka...")

        while True:
            # Run for exactly 60 seconds
            if time.time() > curr_time + 60:
                break
            
            try:
                raw_data = get_data()
                formatted_data = format_data(raw_data)
                
                # Produce the message to the topic
                producer.produce(
                    'users_created', 
                    value=json.dumps(formatted_data).encode('utf-8')
                )
                
                # Serve delivery reports (crucial for confluent_kafka)
                producer.poll(0) 
                
                # Pause for 1 second to avoid hammering the API and getting IP banned
                time.sleep(1) 
                
            except Exception as e:
                logging.error(f'An error occurred while streaming data: {str(e)}')
                # Pause for 2 seconds on failure to prevent infinite crash loops
                time.sleep(2) 
                continue
        
        # Ensure all queued messages are sent before the task finishes
        logging.info("Flushing Producer...")
        producer.flush() 
        logging.info("Streaming complete.")

    stream_data_from_api()

user_automation_dag = user_automation()