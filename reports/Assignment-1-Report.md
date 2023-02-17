# **Assignment 1 Report**

# **Part 1 - Design**

## 1. Explain your choice of the application domain and corresponding types of data to be supported and technologies for **mysimbdp-coredms**. Explain under which situations/assumptions, your platform serves for big data workload

My design for a simple big data platform (**mysimbdp**) is as follows:

- **mysimbdp-coredms**: A key component to store and manage data. For this, **MongoDB** is used because of its scalability and flexibility. It is a NoSQL and schema-less database that stores data in JSON-like documents, and is suitable to store both structured and unstructured data. It can also handle large amounts of data and easy to scale. Furthermore, MongoDB has good documentation and it is easy to implement with Python.
- **mysimbdp-dataingest**: A key component to ingest data from data sources, in this case, from a CSV file, and store the data in **mysimbdp-coredms**. **Apache Kafka** is chosen as the messaging system to do the ingestion. Kafka is a distributed streaming platform that can handle big data and is scalable. It is widely used and also has great documentation.
- **mysimbdp-daas**: A component which is used to store and read data from/into **mysimbdp-coredms**. For this component, **MongoDB Compass** is picked for its simplicity and ease of use.

</br>

![design-diagram](images/design-diagram.png)

Since the dataset I'm using for the demo is time-series data (Taxi trips) and normally, that would involve large volumes of data with a variety of data types, so using Kafka along with MongoDB is suitable for the use case. The platform can handle huge workloads and has high data ingestion rates. Additionally, it is scalable and can be used in a distributed environment.

## 2. Design and explain the interactions among main platform components in your architecture of **mysimbdp**. Explain which would be the third parties (services/infrastructures) that you do not develop for your platform

The platform is composed of three main components, **mysimbdp-coredms**, **mysimbdp-dataingest**, and **mysimbdp-daas**.

Component **mysimbdp-dataingest** consists of the Apache Kafka itself and a *Kafka producer* that reads data from a CSV file and sends it to a Kafka topic. That data is consumed by a *Kafka consumer* which then ingests the data into **mysimbdp-coredms**. Both of the Kafka producer and consumer are written in Python (the codes I used is referenced from existing codes from the [course's tutorial of basickafka](https://version.aalto.fi/gitlab/bigdataplatforms/cs-e4640/-/tree/master/tutorials/basickafka)). On the other hand, component **mysimbdp-coredms** is a MongoDB database cluster that stores the data ingested from the Kafka consumer. Also, the **mysimbdp-daas** component is a MongoDB Compass instance that is used to interact with the database from **mysimbdp-coredms**. I chose not to develop **mysimbdp-daas** component and used MongoDB Compass instead because it is a easy to use GUI tool with a user-friendly interface, as well as a quick performance monitoring feature (which comes in handy, in my opinion).

## 3. Explain a configuration of a cluster of nodes for mysimbdp-coredms so that you prevent a singlepoint-of-failure problem for mysimbdp-coredms for your tenants

To prevent a single-point-of-failure, I set up a replica set of 3 nodes for my MongoDB cluster. In the replica set, one of the instances is primary and the other two are secondaries. The primary instance handles all read and write operations. If the primary goes down, one of the secondaries will be elected to be the new primary. This way, the data is always available and the platform provides high availability.

## 4. You decide a pre-defined level of data replication for your tenants/customers. Explain the level of replication in your design, how many nodes are needed in the deployment of **mysimbdp-coredms** for your choice so that this component can work properly (e.g., the system still supports redundancy in the case of a failure of a node)

As mentioned in the previous answer, the deployment of **mysimbdp-coredms** requires 3 nodes, namely, *mongo1*, *mongo2*, and *mongo3*. The data is replicated in all 3 nodes, so in case of a failure of one of the nodes, the data is still available in the other two nodes. In my setup, I have configured *mongo1* to always be the primary node, and *mongo2* and *mongo3* as secondaries. In case *mongo1* goes down, either *mongo2* or *mongo3* will be elected as the new primary node. Then, when *mongo1* comes back up, it will become primary node again, and both *mongo2* and *mongo3* will go back to be secondary nodes.

## 5. Explain how would you scale **mysimbdp** to allow many tenants using **mysimbdp-dataingest** to push data into **mysimbdp**

To allow many tenants using **mysimbdp-dataingest** to push data into **mysimbdp**, I would scale out Kafka by adding more brokers to the cluster so that workload can be distributed evenly across the brokers (this will also require to do the partition rebalancing) to maintain balance. In addition to that, I also need to scale out MongoDB by adding more nodes to the cluster, then configure them as replica set members so that data can be replicated across those nodes.

</br>

# **Part 2 - Implementation**

## 1. Design, implement and explain one example of the data schema/structure for a tenant whose data will be stored into **mysimbdp-coredms**

The dataset for the demo is a CSV file containing Taxi trips data from [Chicago Taxi Dataset](https://data.cityofchicago.org/Transportation/Taxi-Trips/wrvz-psew/data). The data schema for the dataset is as follows:

| Column      | Data Type   |
| ----------- | ----------- |
| **Trip ID** | object      |
| **Taxi ID** | object      |
| **Trip Start Timestamp** | datetime64[ns] |
| **Trip End Timestamp** | datetime64[ns] |
| **Trip Seconds** | object |
| **Trip Miles** | float64 |
| **Pickup Census Tract** | float64 |
| **Dropoff Census Tract** | float64 |
| **Pickup Community Area** | float64 |
| **Dropoff Community Area** | float64 |
| **Fare** | object |
| **Tips** | float64 |
| **Tolls** | object |
| **Extras** | object |
| **Trip Total** | object |
| **Payment Type** | object |
| **Company** | object |
| **Pickup Centroid Latitude** | float64 |
| **Pickup Centroid Longitude** | float64 |
| **Pickup Centroid Location** | object |
| **Dropoff Centroid Latitude** | float64 |
| **Dropoff Centroid Longitude** | float64 |
| **Dropoff Centroid Location** | object |

Below is an example of one of the records in the dataset:

| Column      | Value   |
| ----------- | ----------- |
| **Trip ID** | 7092034544c29431e1aac6a810fcaadbc79390e8 |
| **Taxi ID** | ddc301af37ee4eec4a70ce3ac1978ab0b8213660c4736e803249a72b090765e1ef6984cf55cd31547e1d4a89a682a97c07a3d75f541d31c27a87bba760ea01b3 |
| **Trip Start Timestamp** | 01/11/2023 18:00 |
| **Trip End Timestamp** | 01/11/2023 18:45 |
| **Trip Seconds** | 2,700 |
| **Trip Miles** | 1 |
| **Pickup Census Tract** | 17031980000 |
| **Dropoff Census Tract** | 17031081700 |
| **Pickup Community Area** | 76 |
| **Dropoff Community Area** | 8 |
| **Fare** | 42 |
| **Tips** | 9.3 |
| **Tolls** | 0 |
| **Extras** | 4 |
| **Trip Total** | 55.3 |
| **Payment Type** | Credit Card |
| **Company** | Taxi Affiliation Services |
| **Pickup Centroid Latitude** | 41.97907082 |
| **Pickup Centroid Longitude** | -87.90303966 |
| **Pickup Centroid Location** | POINT (-87.9030396611 41.9790708201) |
| **Dropoff Centroid Latitude** | 41.89204214 |
| **Dropoff Centroid Longitude** | -87.63186395 |
| **Dropoff Centroid Location** | POINT (-87.6318639497 41.8920421365) |

The data will be encoded into JSON format and stored in MongoDB, specifically, inside a collection called **mycollection** in **mydb** database. Here is an indexed record with the **_id** field added by MongoDB:

![indexed-record](images/indexed-record.png)

## 2. Given the data schema/structure of the tenant (Part 2, Point 1), design a strategy for data partitioning/sharding, explain the goal of the strategy (performance, data regulation and/or what), and explain your implementation for data partitioning/sharding together with your design for replication in Part 1, Point 4, in **mysimbdp-coredms**

Normally, a sharded cluster would be created as part of a data partitioning/sharding strategy based on the data schema, and each shard would be a replica set made up of several nodes. Shard key should have a high cardinality, so in this case, it makes sense to use the **Trip ID** field as the shard key to evenly distribute the data among the cluster's nodes.

However, for the sake of simplicity, I did not implement data partitioning/sharding in my setup. Instead, I just created a single replica set with 3 nodes. This ensures high availability and automated failover in the event of a node failure because the data is replicated across all 3 nodes.

## 3. Assume that you are the tenant, write a **mysimbdp-dataingest** that takes data from your selected sources and stores the data into **mysimbdp-coredms**. Explain what would be the atomic data element/unit to be stored. Explain possible consistency options for writing data in your **mysimbdp-dataingest**

The codes for the components in **mysimbdp-dataingest** are provided in the [code](/code/) directory. The atomic data element/unit to be stored is a JSON object representing a single record in the dataset.

## 4. Given your deployment environment, measure and show the performance (e.g., response time, throughputs, and failure) of the tests for 1, 5, 10, .., n of concurrent **mysimbdp-dataingest** writing data into **mysimbdp-coredms** with different speeds/velocities together with the change of the number of nodes of **mysimbdp-coredms**. Indicate any performance differences due to the choice of consistency options

### **Test 1**

I did the first test by running 1 Kafka producer and **1** Kafka consumer writing data into the database (with a cluster of 3 nodes) with a batch size of 1000 records. The test was run for 11 minutes and I timed the execution time of the test by using the `time` command when running the producer.

![test-1](images/execution-time_1consumer.png)

In the mean time, I also used the command below to monitor the performance of the Kafka consumer:

    watch -n1 bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe

As you can see in the `LAG` column, the consumer was able to keep up with the producer, with the lag events fluctuating between tens to only a few hundreds of events.

![test-1](images/consuming-rate_1consumer.png)

MongoDB Compass was also used to monitor the performance of the database. As the picture below, the database was able to handle the insertion rate of 1000 records/second consistently.

![test-1](images/insert-performance-batchsize-1k_1consumer.png)

</br>

### **Test 2**

Next, I ran the same test with **3** concurrent consumers. The execution time was around 16 minutes. The lag events were also fluctuating between tens to a few hundreds of events, indicating that the consumers were consuming the events at a rate almost identical to the rate of the producer. However, the isertion rate of the database was not as consistent as in the previous test.

![test-2](images/execution-time_3consumers.png)
![test-2](images/consuming-rate_3consumers.png)
![test-2](images/insert-performance-batchsize-1k_3consumers.png)

</br>

### **Test 3**

With **5** concurrent consumers, the execution time was longer at about 24 minutes. The lags across 5 consumers were mostly around tens of events, meaning that the consumers had no trouble keeping up with the producer. Yet, the insertion speed of the consumers to the database was even worse. It was very inconsistent.

![test-3](images/execution-time_5consumers.png)
![test-3](images/consuming-rate_5consumers.png)
![test-3](images/insert-performance-batchsize-1k_5consumers.png)

</br>

## 5. Observing the performance and failure problems when you push a lot of data into **mysimbdp-coredms** (you do not need to worry about duplicated data in **mysimbdp**), propose the change of your deployment to avoid such problems (or explain why you do not have any problem with your deployment)

When I tried to run the test with 5 concurrent consumers inserting data into the database cluster of 3 nodes, I observed that the performance of the platform was not as good as I expected, it was quite the opposite, actually. This was probably due to the fact that my machine was not powerful enough to handle the load of 5 concurrent consumers. The CPU usage was at 100% most of the time. To propose for a change, I would suggest to scale up the number of nodes in the database cluster, and also adjust the `write concern` of the secondaries to `w: 1` to improve the write performance of the database (since the default `write concern` is `w: majority`, which means the majority of the data-bearing members in the replica set must acknowledge a write operation before the operation returns successfully). Additionally, I would also suggest to implement data partitioning/sharding instead of just using a single replica set with 3 nodes. This would probably help to distribute the data evenly among the nodes in the cluster, and also improve the performance of the database.

But in my particular case, I did not implement data partitioning/sharding. An easier solution could be trying to run a single MongoDB instance instead of a replica set, so the data would not be replicated across multiple nodes. This would likely improve the write speed of the database, but it would also mean that the database would not be highly available in the event of a node failure.

</br>

# **Part 3 - Extension**

## 1. Using your **mysimbdp-coredms**, a single tenant can create many different databases/datasets. Assume that you want to support the tenant to manage metadata about the databases/datasets, what types of metadata you would like to support? Can you provide one example of using the metadata to find a dataset?

For better management of the databases/datasets, the types of metadata I would like to support are *dataset name*, *dataset tags*, and *owner*.

For instance, the following example is for a Taxi Trips dataset:

    {
        "dataset_name": "taxi_trips",
        "dataset_tags": ["taxi", "trips", "chicago"],
        "owner": "alice"
    }

That metadata can be used to find all the datasets that are owned by `alice`, have a name of `taxi_trips`, or have a tag of `taxi`.

## 2.  Assume that each of your tenants/users will need a dedicated **mysimbdp-coredms**. Design the data schema of service information for **mysimbdp-coredms** that can be published into an existing registry (like ZooKeeper, consul or etcd) so that you can find information about which **mysimbdp-coredms** is for which tenants/users

## 3. Explain how you would change the implementation of **mysimbdp-dataingest** (in Part 2) to integrate a service discovery feature (no implementation is required)

Since I already used Kafka for the data ingestion, I would use Kafka's built-in Zookeeper for a service discovery feature. Clients can use Zookeeper client library to discover services and their information. The library offers APIs to list registered services, obtain information about particular services, and it also provides a service watcher to watch for changes in the service registry.

## 4. Assume that now only **mysimbdp-daas** can read and write data into **mysimbdp-coredms**, how would you change your **mysimbdp-dataingest** (in Part 2) to work with **mysimbdp-daas**?

I would change the implementation of **mysimbdp-dataingest** to use **Kafka Connect** in that case. Kafka Connect is a tool to stream data between Kafka and other systems. I would use Kafka Connect REST API to implement with **mysimbdp-daas**.

## 5. Assume that you have both **mysimbdp-daas** and **mysimbdp-dataingest** available for tenants/users to write the data into **mysimbdp-coredms**. Explain and provide pros and cons of deployment examples suggesting when a tenant/user should use **mysimbdp-daas** and **mysimbdp-dataingest**

- **mysimbdp-daas** would be a good choice for users who want to write data into the database in a simple and straightforward manner, without having to worry about the details of the implementation. It is also a good option for users who want to write data to the database in a batches rather than streaming it in. The pros of using **mysimbdp-daas** are that it is easy to use, plus, easy to implement. The cons, however, are that it is not as flexible as **mysimbdp-dataingest**, and it is also not as scalable.
- Using **mysimbdp-dataingest** is more flexible and scalable, compared to **mysimbdp-daas**. It is suitable for people who want to have more control over the implementation, but that comes as a downside because it is not as easy to implement and use as **mysimbdp-daas**.
