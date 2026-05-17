import json
import time
import random
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# 1. Base Configurations
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9094']
TELEMETRY_TOPIC = 'grid-telemetry'
GEOGRAPHIC_ZONES = ['zone_north_01', 'zone_south_02', 'zone_east_03']

# 2. Ingestion Channel Initialization
def initialize_topics():
    try:
        # Added api_version here to fix connection handshakes
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, 
            client_id='grid-admin',
            api_version=(7, 8, 3)
        )
        new_topic = NewTopic(name=TELEMETRY_TOPIC, num_partitions=3, replication_factor=1)
        admin_client.create_topics(new_topics=[new_topic], validate_only=False)
        print(f"✅ Data pipeline channel created and ready.")
        admin_client.close()
    except TopicAlreadyExistsError:
        print(f"ℹ️ Core telemetry topic channel confirmed active.")
    except Exception as e:
        print(f"⚠️ Initialization warning: {e}")

if __name__ == "__main__":
    initialize_topics()
    
    # 3. Setup Python Kafka Producer Instance with explicit API version mapping
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        api_version=(7, 8, 3), # This overrides the version guessing bug!
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8')
    )
    
    print("\n🚀 Microgrid Simulation Started! Press Ctrl+C to halt.")
    print("📡 Streaming live solar and wind telemetry values to broker on port 9094...\n")
    
    try:
        while True:
            selected_zone = random.choice(GEOGRAPHIC_ZONES)
            
            # Generate simulated power values
            current_generation = round(random.uniform(10.0, 100.0), 2)
            current_demand = round(random.uniform(40.0, 85.0), 2)
            battery_level = random.randint(15, 95)
            
            telemetry_payload = {
                "zone_id": selected_zone,
                "current_generation_kw": current_generation,
                "current_demand_kw": current_demand,
                "battery_soc_percentage": battery_level,
                "timestamp": int(time.time() * 1000)
            }
            
            # Map zones to distinct partitions automatically via key hashing
            producer.send(
                topic=TELEMETRY_TOPIC,
                key=selected_zone,
                value=telemetry_payload
            )
            
            print(f"🛰️ Telemetry Pushed -> {selected_zone} | Gen: {current_generation}kW | Demand: {current_demand}kW")
            time.sleep(0.5)
            
    except KeyboardInterrupt:
        print("\n🛑 Simulation paused by researcher.")
    finally:
        producer.flush()
        producer.close()
