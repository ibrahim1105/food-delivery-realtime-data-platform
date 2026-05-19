from confluent_kafka.admin import AdminClient
import os


def check_kafka_connection():
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    print(f"Connecting to Kafka at: {bootstrap_servers}")

    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin_client.list_topics(timeout=10)

    print("Kafka connection successful.")
    print("Available topics:")

    for topic_name in sorted(metadata.topics.keys()):
        print(f"- {topic_name}")


if __name__ == "__main__":
    check_kafka_connection()
