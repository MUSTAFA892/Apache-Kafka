# 📨 Apache Kafka with Node.js – Rider Updates Demo

![Image](https://daxg39y63pxwu.cloudfront.net/images/blog/apache-kafka-architecture-/image_589142173211625734253276.png)

![Image](https://miro.medium.com/1%2A-K1CkNCrENJXNrPg2PTETw.jpeg)

![Image](https://www.cloudkarafka.com/img/blog/apache-kafka-partition.png)

## 📌 Overview of Apache Kafka

Apache Kafka is a **distributed event streaming platform** used for building **real-time data pipelines** and **streaming applications**.

### 🔹 Why Kafka?

Kafka is designed to handle:

* **High throughput**
* **Fault tolerance**
* **Horizontal scalability**
* **Real-time event processing**

### 🔹 Core Kafka Concepts

| Concept            | Explanation                                          |
| ------------------ | ---------------------------------------------------- |
| **Producer**       | Sends messages (events) to Kafka                     |
| **Consumer**       | Reads messages from Kafka                            |
| **Topic**          | A logical channel where messages are published       |
| **Partition**      | Subdivision of a topic for parallelism               |
| **Consumer Group** | Multiple consumers sharing load                      |
| **Broker**         | Kafka server that stores data                        |
| **ZooKeeper**      | Manages broker metadata (used in older Kafka setups) |

---

## 🎯 Project Description

This project demonstrates a **real-time rider location update system** using:

* **Node.js**
* **KafkaJS**
* **Dockerized Kafka & ZooKeeper**

### 🧠 Use Case

* Riders send location updates (`north` / `south`)
* Messages are routed to **different partitions**
* Multiple consumers process updates **in parallel**

---

## 🎥 Reference Video

📺 **Apache Kafka Crash Course**
👉 [https://youtu.be/ZJJHm_bd9Zo](https://youtu.be/ZJJHm_bd9Zo)

---

## 📚 Prerequisites

### 🔹 Knowledge

* Node.js (Intermediate)
* Distributed Systems basics

### 🔹 Tools Required

* **Node.js** → [https://nodejs.org/en](https://nodejs.org/en)
* **Docker** → [https://www.docker.com](https://www.docker.com)
* **VS Code** → [https://code.visualstudio.com](https://code.visualstudio.com)

---

## 🐳 Kafka Setup Using Docker

### 1️⃣ Start ZooKeeper (Port 2181)

```bash
docker run -p 2181:2181 zookeeper
```

---

### 2️⃣ Start Kafka Broker (Port 9092)

Replace `<PRIVATE_IP>` with your **local IP** (not `localhost`).

```bash
docker run -p 9092:9092 \
-e KAFKA_ZOOKEEPER_CONNECT=<PRIVATE_IP>:2181 \
-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://<PRIVATE_IP>:9092 \
-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
confluentinc/cp-kafka
```

---

## 📦 Project Structure

```
kafka-node-demo/
│
├── client.js
├── admin.js
├── producer.js
├── consumer.js
└── package.json
```

---

## 🔌 Kafka Client Configuration (`client.js`)

```js
const { Kafka } = require("kafkajs");

exports.kafka = new Kafka({
  clientId: "my-app",
  brokers: ["<PRIVATE_IP>:9092"],
});
```

---

## 🛠️ Admin – Create Topic (`admin.js`)

```js
const { kafka } = require("./client");

async function init() {
  const admin = kafka.admin();

  console.log("Admin connecting...");
  await admin.connect();
  console.log("Admin Connected");

  console.log("Creating Topic [rider-updates]");
  await admin.createTopics({
    topics: [
      {
        topic: "rider-updates",
        numPartitions: 2,
      },
    ],
  });

  console.log("Topic Created Successfully");
  await admin.disconnect();
}

init();
```

📌 **What this does**

* Connects to Kafka
* Creates topic `rider-updates`
* Uses **2 partitions** for parallel consumption

---

## 📤 Producer – Send Rider Updates (`producer.js`)

```js
const { kafka } = require("./client");
const readline = require("readline");

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
});

async function init() {
  const producer = kafka.producer();
  await producer.connect();
  console.log("Producer Connected");

  rl.setPrompt("> ");
  rl.prompt();

  rl.on("line", async (line) => {
    const [riderName, location] = line.split(" ");

    await producer.send({
      topic: "rider-updates",
      messages: [
        {
          partition: location.toLowerCase() === "north" ? 0 : 1,
          key: "location-update",
          value: JSON.stringify({ name: riderName, location }),
        },
      ],
    });
  });
}

init();
```

### 🔍 Key Idea

* `north` → Partition 0
* `south` → Partition 1
* Ensures **logical routing of messages**

---

## 📥 Consumer – Read Messages (`consumer.js`)

```js
const { kafka } = require("./client");
const group = process.argv[2];

async function init() {
  const consumer = kafka.consumer({ groupId: group });

  await consumer.connect();
  await consumer.subscribe({ topics: ["rider-updates"], fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(
        `${group}: [${topic}] PART:${partition} →`,
        message.value.toString()
      );
    },
  });
}

init();
```

---

## ▶️ Running the Application

### 1️⃣ Create Topic

```bash
node admin.js
```

---

### 2️⃣ Start Multiple Consumers

```bash
node consumer.js group-1
node consumer.js group-2
```

📌 Same group → load balanced
📌 Different groups → message broadcast

---

### 3️⃣ Start Producer

```bash
node producer.js
```

### Example Input

```bash
> tony south
> tony north
```

---

## 🧠 What You Learn from This Project

✔ Kafka topic & partitioning
✔ Producer → Broker → Consumer flow
✔ Consumer groups & scalability
✔ Docker-based Kafka setup
✔ Real-time message routing

