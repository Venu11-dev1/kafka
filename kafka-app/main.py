from topics.create_topic import create_topic
from producer.producer import produce_messages
from consumer.consumer import consume_messages

create_topic("multiple_partions")
produce_messages("my-topic-1", "Hello Kafka")
consume_messages("my-topic-1")
