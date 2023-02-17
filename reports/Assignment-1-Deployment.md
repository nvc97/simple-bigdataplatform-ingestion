# **Assignment 1 Deployment**

# **Setting Up**

I followed the instructions on the course's tutorial for [basic-kafka](https://version.aalto.fi/gitlab/bigdataplatforms/cs-e4640/-/tree/master/tutorials/basickafka) (step 1 to step 3) to set up Apache Kafka with 3 brokers running locally on my host machine.

</br>

> **_NOTE:_**  All of my codes including the python scripts, docker-compose.yml file, shell script, and the requirements.txt file are all reside in the [code](/code/) directory.

</br>

Next, install all the packages from the `requirements.txt` file:

    pip install -r requirements.txt

</br>

I chose to run the MongoDB cluster on docker containers using the `docker-compose.yml` file. I also created a shell script called `init-cluster.sh` to initiate the replica set for the MongoDB cluster, and it is located in the [scripts](/code/scripts/) directory.
This part is referenced from the tutorial on [How to deploy a MongoDB replica set using docker-compose](https://blog.devgenius.io/how-to-deploy-a-mongodb-replicaset-using-docker-compose-a538100db471).

To start the database cluster, make sure you are in the [code](/code/) directory and run the following command:

    docker-compose up -d

After the cluster is up and running, initiate the replica set by executing the command:

    docker exec -it mongo1 bash /scripts/init-cluster.sh

Verify that the replica set is initiated:

    docker exec -it mongo1 mongosh --eval "rs.status()"

You should see something similar to this:

![verify_rs_status](images/verify_rs_status.png)

</br>

# **Deployment**

First, create a topic called _taxi-trips_ with 3 partitions and 3 replicas:

    *path-to-kafka-folder*/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 3 --partitions 3 --topic taxi-trips

</br>

Next step is to run the producer and consumer scripts.

But before executing the scripts, let's take a look at the command line arguments for both of the scripts, and also make sure you are in the [code](/code/) directory.

    usage: kafka_producer.py [-h] [-i INPUT_FILE] [-c CHUNKSIZE] [-t TOPIC]

    optional arguments:
    -h, --help              show this help message and exit
    -i INPUT_FILE, --input_file INPUT_FILE
                            Input file
    -c CHUNKSIZE, --chunksize CHUNKSIZE
                            chunk size for big file
    -t TOPIC, --topic TOPIC
                            kafka topic

</br>

    usage: kafka_consumer.py [-h] [-t TOPIC] [-g CONSUMER_GROUP] [-id CONSUMER_ID]

    optional arguments:
    -h, --help              show this help message and exit
    -t TOPIC, --topic TOPIC
                            kafka topic
    -g CONSUMER_GROUP, --consumer_group CONSUMER_GROUP
                            consumer group
    -id CONSUMER_ID, --consumer_id CONSUMER_ID
                            consumer id

</br>

Now we can run the producer script. It will read the data from the `data.csv` file and send it to the _taxi-trips_ topic in chunks of 10 rows with the following command:

    python3 kafka_producer.py -i ../data/data.csv -c 10 -t taxi-trips

In another terminal, run the consumer script to consume the data from the _taxi-trips_ topic, with the consumer group _c_group_1_ and consumer id _consumer1_:

    python3 kafka_consumer.py -t taxi-trips -g c_group_1 -id consumer1

> **_NOTE:_**
>
> - You can run multiple consumer scripts with different consumer group and consumer id to see the data being consumed by multiple consumers in other terminals.
> - Initially, I created the topic with 3 partitions, so it is recommended to run with no more than 3 consumers in the same consumer group. But if you want to run more than 3 consumers, you can alter the topic with more partitions using this command:
>
>   ```bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic taxi-trips --partitions 5```
>
> Please keep in mind that you can only increase the number of partitions, not decrease it.

</br>

# **Monitoring**

To monitor the performance of all the Kafka consumer groups, run the following command in another terminal. This command will print out the consumer group information every second.

    watch -n1 bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe

Furthermore, you can monitor the performance of MongoDB database using MongoDB Compass. You can download it [here](https://www.mongodb.com/products/compass).

Enter the following connection string in the connection field:

```mongodb://localhost:27017/?directConnection=true```