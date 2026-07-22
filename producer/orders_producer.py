import csv
import json 

from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092"
    })

def delivery_report(error,message):
    if error is not None:
        print(f"mesaj gönderilemedi: {error}")
    else:
        print(
                f"order gönderildi: "
                f"key= {message.key().decode('utf-8')}, "
                f"partition= {message.partition()}, "
                f"offset={message.offset()}"
                )

csv_path = "../data/northwind_orders.csv"


with open(csv_path, mode="r", encoding="utf-8") as file:
            reader = csv.DictReader(file)

#mode r = read mode 
#reader = - kolon isimleriyle erişebilme satırı {
 #   "order_id": "10249",
  #  "customer_id": "TOMSP",
   # "employee_id": "6"
            for row in reader:
                order_id = row["order_id"]
                print(f"Gönderiliyor: {order_id}")
                producer.produce(
                      topic="orders",
                      key=order_id,
                      value=json.dumps(row),
                      callback=delivery_report
                )   
#bu sparişi kafkaya koy 

                producer.poll(1)

remaining = producer.flush()
print(remaining)
print("Tüm order kayıtları Kafka'ya gönderildi.")
