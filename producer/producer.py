from kafka import KafkaProducer
import json 

def serialize(v):
    return json.dumps(v).encode("utf-8")

producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=serialize
        )

producer.send(
        "orders",   #mesajın gideceği topic 
        value={    #gönderdiğimiz mesaj 
            "order_id": 1,
            "status": "created"
            }
        )

producer.flush() #bekleyen tüm mesajları gönder 

#mesajlar nerede neden bekliyor (batching) 

producer.close() 

