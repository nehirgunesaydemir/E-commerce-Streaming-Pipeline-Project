import json 

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",  # kafkaya bağlanmak için
    "group.id": "orders-consumer-group"

    })

consumer.subscribe(["orders"])  #hangi topici dinleyeceksin

try:

    while True:
        message = consumer.poll(1.0)  # topicte okumam gerken yeni bir mesja var mı 
                              
                            #varsa bir tanesini verir (message1) 
        if message is None: # 1 saniyede mesaj gelmeyebilir, hata verme başa dön yine dene 
            continue

        if message.error():
            print(f"Consumer error: {message.error()}")
            continue

#producer mesajı JSON olarak gönderir kafka içinde bu veri bytes halinde gelir. 

        message_value = message.value().decode("utf-8")

#message value bytetan pyhton stringe döner 

        order = json.loads(message_value)

        print(order)


except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
