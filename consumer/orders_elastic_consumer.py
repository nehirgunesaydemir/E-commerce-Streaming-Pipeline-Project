import json

from confluent_kafka import Consumer
from elasticsearch import Elasticsearch


consumer = Consumer(
    {
        "bootstrap.servers": "localhost:9092",
        "group.id": "orders-elasticsearch-group",
        "auto.offset.reset": "earliest",
    }
)

consumer.subscribe(["orders"])

es = Elasticsearch("http://localhost:9200")

if not es.ping():
    raise ConnectionError("Elasticsearch bağlantısı kurulamadı.")

print("Elasticsearch bağlantısı başarılı.")

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            print(f"Consumer error: {message.error()}")
            continue

        order = json.loads(message.value().decode("utf-8"))
        if order.get("shipped_date") == "":
            order["shipped_date"] = None
        
        response = es.index(
            index="orders",
            id=order["order_id"],
            document=order,
        )

        print(
            f"Order {order['order_id']} Elasticsearch'e kaydedildi. "
            f"Result: {response['result']}"
        )

except KeyboardInterrupt:
    print("Elasticsearch consumer durduruldu.")

finally:
    consumer.close()
