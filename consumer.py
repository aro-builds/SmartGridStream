import json
import time
from kafka import KafkaConsumer

# 1. Connection Configurations pointing to port 9094
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9094']
TELEMETRY_TOPIC = 'grid-telemetry'

if __name__ == "__main__":
    # 2. Setup the Smart Grid Balancer Consumer
    consumer = KafkaConsumer(
        TELEMETRY_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        api_version=(3, 7, 0),  # Matches our Apache Kafka container image version
        group_id='grid-controllers',  # Consumer Group ID for parallel processing
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        key_deserializer=lambda x: x.decode('utf-8') if x else None,
        auto_offset_reset='latest'  # Always focus on live, real-time energy shifts
    )
    
    print("🧠 Smart Grid Real-Time Balancing Engine Active...")
    print("📊 Monitoring localized zone power matrices continuously...\n")
    
    try:
        while True:
            # FIX: Using explicit poll intervals instead of an iterator loop
            # This completely bypasses the Python 3.12 selectors.py -1 bug!
            message_pack = consumer.poll(timeout_ms=500, max_records=10)
            
            if not message_pack:
                # No new messages in this 500ms cycle, keep loop alive quietly
                continue
                
            for tp, messages in message_pack.items():
                for message in messages:
                    grid_data = message.value
                    zone = grid_data['zone_id']
                    generation = grid_data['current_generation_kw']
                    demand = grid_data['current_demand_kw']
                    battery_soc = grid_data['battery_soc_percentage']
                    
                    # CORE ALGORITHM: Calculate net power balance
                    net_power = round(generation - demand, 2)
                    
                    print(f"📋 Analysing {zone} -> Net Balance: {net_power:+.2f} kW")
                    
                    # CRITICAL THRESHOLD TRIGGERS:
                    if net_power < 0:
                        print(f"   ⚠️ WARNING: Local generation deficit in {zone}!")
                        
                        # Check if regional storage batteries have enough charge to compensate
                        if battery_soc > 20:
                            needed_power = abs(net_power)
                            print(f"   🔋 ACTION REQUIRED: Triggering local battery array discharge!")
                            print(f"   ⚡ INJECTION: Injecting {needed_power} kW from reserve storage into {zone} microgrid.")
                        else:
                            print(f"   🚨 CRITICAL DEFICIT: Local reserves depleted ({battery_soc}% SoC)!")
                            print(f"   ⚠️ EMERGENCY ACTION: Requesting cross-zone macro-grid power redirection to {zone}!")
                    else:
                        print(f"   ✅ STABLE: Generation exceeds local load. Storing excess +{net_power} kW into reserves.")
                        
                    print("-" * 65)
            
            # Tiny sleep interval to stay friendly to your CPU
            time.sleep(0.1)
            
    except KeyboardInterrupt:
        print("\n🛑 Grid tracking paused by operator.")
    finally:
        consumer.close()
