import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from kafka import KafkaConsumer
from models import ride_deserializer

server = 'localhost:9092'
topic_name = 'green-trips'

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset='earliest',
    group_id='rides-console',
    value_deserializer=ride_deserializer
)

print(f"Listening to {topic_name}...")


longest_trip_count = 0

for message in consumer:
    ride = message.value

    if ride.trip_distance > 5.0:
        longest_trip_count += 1

    pickup_dt = datetime.fromtimestamp(ride.lpep_pickup_datetime / 1000)
    dropoff_dt = datetime.fromtimestamp(ride.lpep_dropoff_datetime / 1000)
    
    print(
        f"Received: PU={ride.PULocationID}, DO={ride.DOLocationID}, "
        f"passengers={ride.passenger_count}, distance={ride.trip_distance}, "
        f"tip=${ride.tip_amount:.2f}, total=${ride.total_amount:.2f}, "
        f"pickup={pickup_dt}, dropoff={dropoff_dt}"
    )
    
    
    print(f"Trips with distance greater than 5km: {longest_trip_count}")

consumer.close()