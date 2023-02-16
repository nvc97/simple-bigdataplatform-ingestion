# **Assignment 1 Report**

# **Part 1 - Design**

## 1. Explain your choice of the application domain and corresponding types of data to be supported and technologies for **mysimbdp-coredms**. Explain under which situations/assumptions, your platform serves for big data workload

My design for a simple big data platform (**mysimbdp**) is as follows:

* **mysimbdp-coredms**: A key component to store and manage data. For this, **MongoDB** is used because of its scalability and flexibility. It is a NoSQL and schema-less database that stores data in JSON-like documents, and is suitable to store both structured and unstructured data. It can also handle large amounts of data and easy to scale. Furthermore, MongoDB has good documentation and it is easy to implement with Python.
* **mysimbdp-dataingest**: A key component to ingest data from data sources, in this case, from a CSV file, and store the data in **mysimbdp-coredms**. **Apache Kafka** is chosen as the messaging system to do the ingestion. Kafka is a distributed streaming platform that can handle big data and is scalable. It is widely used and also has great documentation.
* **mysimbdp-daas**: A component which is used to store and read data from/into **mysimbdp-coredms**. For this component, **MongoDB Compass** is picked for its simplicity and ease of use.

</br>

![design-diagram](images/design-diagram.png)

Since the dataset I'm using for the demo is time-series data (Taxi trips) and normally, that would involve large volumes of data with a variety of data types, so using Kafka along with MongoDB is suitable for the use case. The platform can handle huge workloads and has high data ingestion rates. Additionally, it is scalable and can be used in a distributed environment.

## 2. Design and explain the interactions among main platform components in your architecture of **mysimbdp**. Explain which would be the third parties (services/infrastructures) that you do not develop for your platform

The platform is composed of three main components, **mysimbdp-coredms**, **mysimbdp-dataingest**, and **mysimbdp-daas**.

Component **mysimbdp-dataingest** consists of the Apache Kafka itself and a *Kafka producer* that reads data from a CSV file and sends it to a Kafka topic. That data is consumed by a *Kafka consumer* which then ingests the data into **mysimbdp-coredms**. Both of the Kafka producer and consumer are written in Python (the codes I used is referenced from existing codes from the [course's tutorial of basickafka](https://version.aalto.fi/gitlab/bigdataplatforms/cs-e4640/-/tree/master/tutorials/basickafka)). On the other hand, component **mysimbdp-coredms** is a MongoDB database cluster that stores the data ingested from the Kafka consumer. Also, the **mysimbdp-daas** component is a MongoDB Compass instance that is used to interact with the database from **mysimbdp-coredms**. I chose not to develop **mysimbdp-daas** component and used MongoDB Compass instead because it is a easy to use GUI tool with a user-friendly interface, as well as a quick performance monitoring feature (which comes in handy, in my opinion).

## 3. Explain a configuration of a cluster of nodes for mysimbdp-coredms so that you prevent a singlepoint-of-failure problem for mysimbdp-coredms for your tenants

To prevent a single-point-of-failure, I set up a replica set of 3 nodes for my MongoDB cluster. In the replica set, one of the instances is primary and the other two are secondaries. The primary instance handles all read and write operations. If the primary goes down, one of the secondaries will be elected to be the new primary. This way, the data is always available and the platform provides high availability.

## 4. You decide a pre-defined level of data replication for your tenants/customers. Explain the level of replication in your design, how many nodes are needed in the deployment of **mysimbdp-coredms** for your choice so that this component can work properly (e.g., the system still supports redundancy in the case of a failure of a node)

As mentioned in the previous answer, the deployment of **mysimbdp-coredms** requires 3 nodes, namely *mongo1*, *mongo2*, and *mongo3*. The data is replicated in all 3 nodes, so in case of a failure of one of the nodes, the data is still available in the other two nodes. In my setup, I have configured *mongo1* to always be the primary node, and *mongo2* and *mongo3* as secondaries. In case *mongo1* goes down, either *mongo2* or *mongo3* will be elected as the new primary node. Then, when *mongo1* comes back up, it will become primary node again, and both *mongo2* and *mongo3* will go back to be secondary nodes.

## 5. Explain how would you scale **mysimbdp** to allow many tenants using **mysimbdp-dataingest** to push data into **mysimbdp**

To allow many tenants using **mysimbdp-dataingest** to push data into **mysimbdp**, I would scale out Kafka by adding more brokers to the cluster so that workload can be distributed evenly across the brokers (this will also require to do the partition rebalancing) to maintain balance. In addition to that, I also need to scale out MongoDB by adding more nodes to the cluster, then configure them as replica set members so that data can be replicated across those nodes.

</br>

# **Part 2 - Implementation**