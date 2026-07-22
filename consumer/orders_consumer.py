import json 
import psycopg

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",  # kafkaya bağlanmak için
    "group.id": "orders-consumer-group"
    })

connection = psycopg.connect(
        host="localhost",
        port=5433,
        dbname="ecommerce",
        password="nehir123"
        )

cursor = connection.cursor()
print("PostgreSQL bağlantısı başarılı")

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
#print(order) yerine 
#postgreSQL e bir SQL komutu gönder => sql'i elle terminale yazmamak için
#orders tablosuna yeni bir satır ekle. değerleri bu sütunlara yerleştir

        cursor.execute(             
                    

                """
                INSERT INTO orders (

                            
                    order_id,
                    customer_id,
                    employee_id,
                    order_date,
                    required_date,
                    shipped_date,
                    ship_via,
                    freight,
                    ship_name,
                    ship_address,
                    ship_city,
                    ship_region,
                    ship_postal_code,
                    ship_country
                )       
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) 
                """,

                (
                    order["order_id"],    #dictionarynin içinden order_id'yi alır. => 10248
                    order["customer_id"], #VINET
                    order["employee_id"],
                    order["order_date"],
                    order["required_date"],
                    order["shipped_date"],
                    order["ship_via"],
                    order["freight"],
                    order["ship_name"],
                    order["ship_address"],
                    order["ship_city"],
                    order["ship_region"],
                    order["ship_postal_code"],
                    order["ship_country"]
                )   
)   

        connection.commit()    #commit => yapıla değişikliği kesinlkle veritabanına kaydet

        print(f"Order {order['order_id']} PostgreSQL'e kaydedildi.")  #terminalde görmek için 


except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
