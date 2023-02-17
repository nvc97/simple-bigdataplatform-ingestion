# Assignment 1 100524936

This repository contains the codes and reports for Assignment 1 of 
CS-E4640 Big Data Platforms.

All the reports are in the `reports` folder, including the final report and the deployment documentation.

The codes are in the `code` folder. The `code` folder contains the following files and subfolder:

- `scripts/`: contains the `init-cluster.sh` for initiating the replica set for the MongoDB cluster.
- `docker-compose.yml`: the docker-compose file for deploying the MongoDB cluster.
- `kafka_producer.py`: the Python script for producing the data to the Kafka cluster.
- `kafka_consumer.py`: the Python script for consuming the data from the Kafka cluster and inserting the data to the MongoDB cluster.
- `requirements.txt`: the requirements file for the Python scripts.

The sample data is in the `data` folder, which contains the `data.csv` file.
