'''
This code is based on the existing code from the course's tutorial from the following link:
https://version.aalto.fi/gitlab/bigdataplatforms/cs-e4640/-/tree/master/tutorials/basickafka
'''
import argparse
from confluent_kafka import Producer
import pandas as pd
import json
import datetime

'''
A common, known function used for jsonifying a timestamp into a string
'''
def datetime_converter(dt):
    if isinstance(dt, datetime.datetime):
        return dt.__str__()
'''
A common way to get the error if something is wrong with
the delivery
'''
def kafka_delivery_error(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')

KAFKA_BOOTSTRAP_SERVER="localhost:9092, localhost:9093, localhost:9094"

'''
The following code emulates the situation that we have real time data to be sent to kafka
'''
if __name__ == '__main__':
    # Parse arguments
    parser = argparse.ArgumentParser()
    parser.add_argument('-i', '--input_file', help='Input file')
    parser.add_argument('-c', '--chunksize', help='chunk size for big file')
    parser.add_argument('-t', '--topic', help='kafka topic')
    args = parser.parse_args()
    '''
    Because the KPI file is big, we emulate by reading chunk, using iterator and chunksize
    '''
    INPUT_DATA_FILE = args.input_file
    chunksize = int(args.chunksize)
    KAFKA_TOPIC = args.topic

    # Read the data from the CSV file in chunks
    input_data = pd.read_csv(INPUT_DATA_FILE,parse_dates=['Trip Start Timestamp', 'Trip End Timestamp'],iterator=True,chunksize=chunksize)
    kafka_producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVER})
    for chunk_data in input_data:
        '''
        now process each chunk
        '''
        chunk=chunk_data.dropna()
        for index, row in chunk.iterrows():
            '''
            Assume that when some data is available, we send it to Kafka in JSON
            '''
            json_data = json.dumps(row.to_dict(), default=datetime_converter).encode('utf-8')
            # check if any event/error sent
            print(f'DEBUG: Send {json_data} to Kafka')
            kafka_producer.produce(KAFKA_TOPIC, json_data, callback=kafka_delivery_error)
            kafka_producer.flush()
