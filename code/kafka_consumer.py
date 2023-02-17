'''
This code is based on the existing code from the course's tutorial from the following link:
https://version.aalto.fi/gitlab/bigdataplatforms/cs-e4640/-/tree/master/tutorials/basickafka
'''
from confluent_kafka import Consumer
from pymongo import MongoClient
import argparse
import json

KAFKA_BOOTSTRAP_SERVER="localhost:9092, localhost:9093, localhost:9094"


if __name__ == '__main__':

    # Parse arguments
    parser = argparse.ArgumentParser()
    parser.add_argument('-t', '--topic', help='kafka topic')
    parser.add_argument('-g', '--consumer_group', help='kafka topic')
    parser.add_argument('-id', '--consumer_id', help='kafka topic')
    args = parser.parse_args()
    # declare the topic and consumer group
    kafka_consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVER,
        'group.id': args.consumer_group,
        'client.id': args.consumer_id,
        'auto.offset.reset': 'earliest',
        })
    kafka_consumer.subscribe([args.topic])


    # Connect to MongoDB
    connection_string = 'mongodb://localhost:27017/?replicaSet=myReplicaSet&directConnection=true'
    client = MongoClient(connection_string)
    db = client['mydb']
    collection = db['mycollection']
    
    # Set the batch size
    batch_size = 1000
    # Initialize an empty list to store the documents
    docs = []

    try:
        while True:
            # Consume a message from kafka
            msg = kafka_consumer.poll(0.0)
            if msg is None:
                continue
            if msg.error():
                print(f'Consumer error: {msg.error()}')
                continue

            json_value = json.loads(msg.value().decode('utf-8'))

            # Append the json object to the list
            docs.append(json_value)
            
            # Insert docs into MongoDB when the batch size is reached, then empty the list
            if len(docs) == batch_size:
                collection.insert_many(docs)
                docs = []    

            print(f'Received message: {json_value}')

    except KeyboardInterrupt:
        pass
    
    # Insert any remaining documents into MongoDB
    if len(docs) < batch_size:
        collection.insert_many(docs)
    
    kafka_consumer.close()
    client.close()