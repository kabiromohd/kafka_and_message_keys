# kafka_and_message_keys

## Why Message Keys Matter in Kafka

Imagine you're building a real-time data pipeline for an e-commerce platform. Customers are placing orders every second, and you need to process their transactions reliably.

How do you ensure that orders from the same customer are processed in the correct order?

The answer: Key-Based Partitioning in Kafka.

### How it works
Suppose every order is published to an orders topic using the customer's ID as the message key.

customer_101 → Order 1

customer_101 → Order 2

customer_101 → Order 3

Kafka's default key-based partitioning sends these messages to the same partition, provided the partitioning configuration remains unchanged.

### Why does this matter?

✅ Ordering: Events for the same customer maintain their order within a partition.

✅ Scalability: Different partitions can be processed in parallel.

✅ Consistency: Related events can be processed sequentially by consumers.


### Real-world applications of Key-Based Partitioning in Kafka.

- Payment processing
- Customer activity tracking
- Inventory updates
- Fraud detection.

### Key takeaway: 
- A Kafka message key is not just metadata
- It helps determine where an event is stored
- Can influence how reliably related events are processed.

Kafka guarantees ordering within a partition, not across multiple partitions. As data engineers, understanding when to use a message key is essential when designing reliable streaming pipelines.

### Reproducibility Instructions

```
git clone https://github.com/kabiromohd/kafka_and_message_keys.git

cd kafka_and_message_keys

python -m venv env && source env/bin/activate

pip install -r requirements.txt

docker compose up -d
```
### Check Services are up
```
docker compose ps
```
Once the services are up and running

### Create Topics on the Control Centre
Launch the Kafka control center via URL ```http://localhost:9021```

From the Control Centre UI

Create these topics with 3 partitions:
- Topic1: ```messages_with_key```
- Topic2: ```messages_without_key```

### Run the producers applications
- ⁠Write messages with key to see if the same message with the same key go into the same partition.
- ⁠Write messages without key and see if the messages are going to be distributed in a round robin fashion.

Run the below command to achieve that.
  
```
python producer.py

python producer_key.py
```

Goto to the control center and check the kafka message logs to see how the events are stored in the partitions for the two producers.
