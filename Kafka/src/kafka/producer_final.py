## Code by James faloon 2026 
from kafka import KafkaProducer
import sys
import time
try :

    name = "James Faloon"
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        key_serializer=lambda k : k.to_bytes(4, byteorder='big'), #integer 
        value_serializer=lambda v : v.encode('utf-8')
    )

    ## the likely change that needs to be made on the final exam 
    for i in range(1, int(sys.argv[2]) + 1):
        producer.send(sys.argv[1], key = 1, value=f"{str(i)} -  {name}") ## if the code asks you to send a  type of message change this line 
        time.sleep(0.15)

    producer.close()
    print ("message send successfully")


except Exception as e :
    print ("Kafka not available ", e)
