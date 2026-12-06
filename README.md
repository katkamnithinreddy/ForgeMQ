# ForgeMQ

# ForgeMQ – Message Broker Built with Java and Spring Boot

A backend message broker that implements topic-based message publishing, partition-based message storage, consumer groups, message acknowledgments, retry handling, and consumer coordination.

---

## 1. Project Overview

ForgeMQ is a message broker developed using Java, Spring Boot, and PostgreSQL. It provides a mechanism for producers to publish messages and consumers to retrieve and process them through a structured messaging workflow.

The system organizes messages into topics and partitions, allowing messages to be distributed and consumed independently. It supports consumer groups, partition assignments, offset management, acknowledgment handling, and automatic retry mechanisms.

The project focuses on understanding and implementing core message broker concepts, particularly reliable message processing, concurrent operations, consumer coordination, and failure recovery.

### Project Objectives

- Implement a topic-based messaging architecture.
- Support partition-based message organization.
- Manage consumer groups and partition assignments.
- Maintain message processing state and consumer offsets.
- Handle message failures through retries and a Dead Letter Queue.
- Explore concurrency control and reliable message delivery.

---

## 2. Key Features

### Message Management
- Topic creation and management.
- Message publishing through REST APIs.
- Partition-based message storage.
- Message key-based partition selection.
- Sequential offsets within individual partitions.

### Consumer Management
- Consumer registration.
- Consumer group management.
- Partition assignment among consumers.
- Round-robin partition assignment.
- Consumer group rebalancing when membership changes.

### Message Processing
- Consumer-based message delivery.
- Message acknowledgment (ACK).
- Negative acknowledgment (NACK).
- Consumer group-specific offset management.
- Processing state tracking.

### Reliability and Failure Handling
- Automatic message retry scheduling.
- Exponential backoff for retry attempts.
- Maximum retry limit.
- Dead Letter Queue (DLQ) for messages that exceed the retry limit.
- Heartbeat-based consumer monitoring.
- Delivery leases for recovering messages after consumer failures.
- Generation-based validation to prevent stale consumers from processing messages.

### Concurrency Management
- Database transactions for critical operations.
- Pessimistic locking for coordinating concurrent operations.
- Protection against duplicate message delivery during concurrent consumer fetches.
- Consistent partition offset management.

---

## 3. Technology Stack

 Programming Language=Java 17
 Backend Framework=Spring Boot
 Database=PostgreSQL
 ORM=Hibernate
 Persistence Layer=Spring Data JPA
 Build Tool=Maven
 Testing Framework =JUnit 5
 Mocking Framework=Mockito
 Integration Testing=Testcontainers
 Version Control=Git and GitHub
 API Testing=Postman

---

## 4. System Architecture

ForgeMQ follows a layered backend architecture in which REST controllers handle client requests, service classes implement messaging operations, repositories manage database interactions, and PostgreSQL provides persistent storage.

### High-Level Architecture

![High Level Architecture](docs/ForgeMQ-images/high_level_design.png)

### Main Components

**1. REST API Layer**
- Exposes endpoints for topic creation, message publishing, consumer registration, message fetching, ACK, and NACK operations.

**2. Message Service**
- Handles message publishing.
- Selects a partition based on the message key.
- Assigns sequential offsets within partitions.
- Persists messages in PostgreSQL.

**3. Consumer Service**
- Handles consumer registration and message fetching.
- Validates consumer assignments and generations.
- Manages message acknowledgment and rejection.
- Coordinates message processing attempts.

**4. Consumer Group Manager**
- Manages consumer group membership.
- Assigns partitions among active consumers.
- Performs rebalancing when consumer membership changes.
- Maintains consumer group coordination.

**5. Retry Scheduler**
- Identifies messages eligible for retry.
- Applies scheduled redelivery.
- Supports maximum retry limits and failure handling.

**6. PostgreSQL**
- Stores topics, partitions, messages, consumers, consumer groups, assignments, offsets, and processing attempts.
- Maintains persistent messaging and processing state.


## 5. Database Design

ForgeMQ uses PostgreSQL for persistent storage. The database is designed to manage topics, partitions, messages, consumer groups, partition assignments, message-processing attempts, and consumer offsets.

### 5.1 Core Entities

Topic=Represents a logical channel where producers publish messages. 
Partition=Divides a topic into independently managed message sequences. 
Message=Stores the message payload, topic, partition, and partition offset. 
Consumer=Represents a registered message consumer. 
ConsumerGroup=Coordinates multiple consumers that share message-processing work. 
ConsumerGroupTopic=Maintains topic subscriptions for consumer groups. 
ConsumerPartitionAssignment=Tracks partition assignments and assignment generations. 
ConsumerGroupPartitionOffset=Stores the committed offset for each consumer group and partition. 
ConsumerMessageAttempt=Tracks message-processing state, retry count, delivery lease, and processing metadata. 
DeadLetterQueue=Stores messages that exceed the configured retry limit. 

### 5.2 Entity Relationships

- A topic contains multiple partitions.
- A topic can contain multiple messages.
- A partition stores multiple messages in an ordered offset sequence.
- A consumer group can contain multiple consumers.
- A consumer group can subscribe to multiple topics.
- Consumer partition assignments track which consumer owns a partition within a group.
- Each consumer group maintains its own committed offset for each partition.
- Consumer message attempts track processing independently for each consumer group and message.

### 5.3 Entity Relationship Diagram

![ER diagram](doc/ForgeMQ/ER_diagram.png)

### 5.4 Important Database Design Decisions

**Partition-level offsets**

Messages maintain sequential offsets within their respective partitions. This allows consumers to track progress independently for each partition.

**Consumer group-specific offsets**

Each consumer group maintains its own committed offset for a partition. This allows different consumer groups to process the same messages independently.

**Message processing attempts**

The `ConsumerMessageAttempt` entity tracks processing state, retry count, delivery timestamps, lease information, and assignment generation.

A unique constraint on `(consumer_group_id, message_id)` ensures one processing-attempt record per message within a consumer group.

**Partition assignments**

The assignment entity tracks consumer ownership of partitions and the generation associated with that assignment. This helps validate whether a consumer is operating with the current assignment.

**Dead Letter Queue**

Messages that exceed the maximum retry limit are moved into the Dead Letter Queue for failure tracking and later inspection. 


## 6. Message Processing Workflow

ForgeMQ follows a structured message lifecycle, from publishing to successful acknowledgment or failure handling.

### 6.1 Message Publishing

1. Producer sends a message through the REST API.
2. Message Service identifies the target topic.
3. A partition is selected based on the message key.
4. A sequential offset is assigned within the partition.
5. The message is persisted in PostgreSQL.

### 6.2 Message Consumption

1. Consumer requests messages from the broker.
2. Broker validates the consumer's status and partition assignment.
3. The next available message is retrieved using the consumer group's committed offset.
4. A processing attempt is created or updated.
5. The message is delivered to the consumer.

### 6.3 Acknowledgment (ACK)

When processing succeeds:

1. Consumer sends an ACK request.
2. Broker validates the consumer and assignment generation.
3. Message processing status changes to `ACKED`.
4. Consumer group offset advances after contiguous messages are acknowledged.

### 6.4 Negative Acknowledgment (NACK)

When processing fails:

1. Consumer sends a NACK request.
2. Broker records the failure reason.
3. Retry count is incremented.
4. A retry time is scheduled using exponential backoff.
5. The message becomes eligible for redelivery.

### 6.5 Dead Letter Queue (DLQ)

If a message exceeds the configured maximum retry limit:

1. The message is marked as `FAILED`.
2. Its failure details are stored in the Dead Letter Queue.
3. The message is no longer eligible for normal retry processing.

### Message Lifecycle

![Message Life Cycle ](docs/ForgeMQ_images/Message_life_cycle.png)

## 7. Consumer Groups and Rebalancing

ForgeMQ supports consumer groups to allow multiple consumers to share message-processing workloads.

### Key Concepts

- **Consumer Group:** A group of consumers that coordinate message consumption.
- **Partition Assignment:** Partitions are assigned among active consumers using round-robin distribution.
- **Heartbeat Monitoring:** Tracks consumer activity and identifies inactive consumers.
- **Rebalancing:** Redistributes partitions when consumers join or become inactive.
- **Generation Control:** Prevents consumers with outdated assignments from processing messages.

### Rebalancing Workflow

1. A consumer joins or becomes inactive.
2. The broker detects the membership change.
3. The consumer group generation is incremented.
4. Partitions are reassigned among active consumers.
5. Consumers continue processing with updated assignments.

## 8. Reliability and Concurrency

ForgeMQ incorporates database-level concurrency control and failure-recovery mechanisms to maintain consistent message processing.

### Reliability Mechanisms

- **Database Transactions:** Maintain consistency during publishing, acknowledgment, and message-processing operations.
- **Pessimistic Locking:** Coordinates concurrent operations on critical database records.
- **Offset Management:** Advances consumer group offsets only when messages are successfully acknowledged in sequence.
- **Delivery Leases:** Allow messages to be recovered when a consumer fails during processing.
- **Retry Scheduling:** Uses exponential backoff to schedule failed-message redelivery.
- **Generation Validation:** Prevents consumers with stale partition assignments from processing messages.
- **Heartbeat Monitoring:** Detects inactive consumers and triggers rebalancing.

### Concurrency Handling

ForgeMQ focuses on protecting critical operations against concurrent execution, including:

- Concurrent message publishing.
- Concurrent consumer message fetching.
- Concurrent message acknowledgment.
- Consumer group rebalancing.

Integration tests using PostgreSQL and Testcontainers are used to validate concurrency-related behavior. 


## 9. REST API Documentation

ForgeMQ provides REST APIs for topic management, message publishing, partition management, consumer registration, consumer group coordination, and message processing.

### 9.1 Topic APIs

Base URL: `/api/topics`


POST /api/topics Create a topic
GET /api/topics  Retrieve all topics 
GET /api/topics/{id}  Retrieve topic by ID 
GET /api/topics/delete/{id}  Delete a topic 

### 9.2 Message APIs

Base URL: /api/topics


POST /api/topics/{topicName}/messages Publish a message to a topic
GET /api/topics/{topicName}/messages  Retrieve messages belonging to a topic 

### 9.3 Partition APIs

Base URL: /api/partitions

POST /api/partitions Create a partition 
GET /api/partitions Retrieve all partitions 
GET /api/partitions/topic/{topicId} Retrieve partitions belonging to a topic 

### 9.4 Consumer APIs

Base URL: /api/consumers


POST api/consumers | Register a consumer 
GET /api/consumers` | Retrieve all consumers 
GET  /api/{topicname}/consumers | Retrieve consumers associated with a topic 
GET /api/consumers/{consumerId}/messages` | Fetch messages for a consumer 
DELETE /api/consumers/{consumerId}` | Delete a consumer 
POST /api/consumers/{consumerId}/ack` | Acknowledge message processing 
POST /api/consumers/{consumerId}/nack` | Negatively acknowledge message processing 
POST /api/consumers/{consumerId}/heartbeat` | Send consumer heartbeat 

### 9.5 Consumer Group APIs

Base URL: /api/consumer-groups

POST /api/consumer-groups  Create a consumer group 
GET /api/consumer-groups  Retrieve all consumer groups

### 9.6 Consumer Group Subscription APIs

Base URL: `/api/consumer-group-topics`


POST  /api/consumer-group-topics/{consumergroupid}/{topicname}/subscribe  Subscribe a consumer group to a topic 

### 9.7 Consumer Partition Assignment APIs

Base URL: `/api/consumer-partition-assignments`


POST   /api/consumer-partition-assignments/assign | Assign a partition to a consumer within a consumer group 

**Required query parameters:**
- `consumerGroupId`
- `consumerId`
- `partitionId`

### 9.8 Example API Requests

**Publish a message**

`POST /api/topics/{topicName}/messages`

{
  "payload": "Order created",
  "messageKey": "order-101"
}

**Register a consumer**

`POST /api/consumers`

Request body depends on `ConsumerRequestDTO`.

**Acknowledge a message**

`POST /api/consumers/{consumerId}/ack`

Request body uses `AckRequestDTO`.

**Subscribe a consumer group to a topic**

`POST /api/consumer-group-topics/{consumergroupid}/{topicname}/subscribe`

**Assign a partition**

`POST /api/consumer-partition-assignments/assign?consumerGroupId=1&consumerId=1&partitionId=1`



10. Project Setup and Installation

-perequisites (Git and Docker Desktop).
-Clone the repository.
-Start ForgeMQ using docker compose up --build.
-Access the application at http://localhost:8080.
-Stop containers using docker compose down. 

## 11. Testing

ForgeMQ uses automated testing to validate business logic, database operations, message processing, and concurrency behavior.

### Testing Technologies

- **JUnit 5:** Test execution and assertions.
- **Mockito:** Mocking dependencies and testing service-layer logic.
- **Spring Boot Test:** Integration testing of application components.
- **Testcontainers:** Running integration tests against PostgreSQL in Docker containers.

### Test Coverage Areas


Message Publishing = Partition selection and offset generation 
Consumer Fetching = Message delivery and assignment validation 
ACK/NACK = Acknowlegdgment and failure handling 
Retry Mechanism = Retry scheduling and maximum retry limits 
Consumer Groups = Group isolation and partition assignments 
Rebalancing = Partition redistribution 
Concurrency = Simultaneous publishing, fetching, and acknowledgment 

### Run Tests

Run all tests:

./mvnw test

Run a specific test:

./mvnw -Dtest=TestClassName test
