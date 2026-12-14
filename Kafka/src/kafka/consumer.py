from kafka import KafkaConsumer
import sys 

try : 
    consumer = KafkaConsumer(sys.argv[1],
                             bootstrap_servers='localhost:9092',
                             group_id='group-1',
                             auto_offset_reset='earliest',
                             enable_auto_commit=False,
                             value_deserializer=lambda v : v.decode('utf-8')
                             )


    
    for message in consumer:
        if int(message.value.split("=")[1]) % 2 == 1:
            print (message.value)
            consumer.commit()
except Exception as e :
    print (f"Consumer Error : {e}" )