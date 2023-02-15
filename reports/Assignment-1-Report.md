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

