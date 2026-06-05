from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

# ============================================
# KONFIGURACJA
# ============================================

TOPIC = 'smart_home'
BROKER = 'broker:9092'

producer = KafkaProducer(
    bootstrap_servers=BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# ============================================
# DANE
# ============================================

rooms = [
    "salon",
    "kuchnia",
    "sypialnia",
    "łazienka",
    "garaż",
    "przedpokój"
]

motion_locations = [
    "salon",
    "kuchnia",
    "ogród",
    "garaż",
    "wejście"
]

# ============================================
# GENERATORY ZDARZEŃ
# ============================================

def generate_light_event(event_id):
    room = random.choice(rooms)

    return {
        "event_id": f"LIGHT_{event_id}",
        "device_type": "light",
        "room": room,
        "status": random.choice(["ON", "OFF"]),
        "brightness": random.randint(20, 100),
        "timestamp": datetime.now().isoformat()
    }


def generate_fridge_event(event_id):
    door_open = random.choice([True, False])

    return {
        "event_id": f"FRIDGE_{event_id}",
        "device_type": "fridge",
        "room": "kuchnia",
        "door_status": "OPEN" if door_open else "CLOSED",
        "open_duration_sec": random.randint(5, 180) if door_open else 0,
        "temperature": round(random.uniform(2.0, 8.0), 1),
        "timestamp": datetime.now().isoformat()
    }


def generate_oven_event(event_id):
    is_on = random.choice([True, False])

    return {
        "event_id": f"OVEN_{event_id}",
        "device_type": "oven",
        "room": "kuchnia",
        "status": "ON" if is_on else "OFF",
        "temperature": random.randint(100, 250) if is_on else 0,
        "working_time_min": random.randint(1, 120) if is_on else 0,
        "timestamp": datetime.now().isoformat()
    }


def generate_stove_event(event_id):
    is_on = random.choice([True, False])

    return {
        "event_id": f"STOVE_{event_id}",
        "device_type": "stove",
        "room": "kuchnia",
        "status": "ON" if is_on else "OFF",
        "burner_level": random.randint(1, 9) if is_on else 0,
        "working_time_min": random.randint(1, 90) if is_on else 0,
        "timestamp": datetime.now().isoformat()
    }


def generate_motion_event(event_id):
    location = random.choice(motion_locations)

    return {
        "event_id": f"MOTION_{event_id}",
        "device_type": "motion_sensor",
        "location": location,
        "motion_detected": random.choice([True, False]),
        "timestamp": datetime.now().isoformat()
    }


def generate_tv_event(event_id):
    is_on = random.choice([True, False])

    return {
        "event_id": f"TV_{event_id}",
        "device_type": "tv",
        "room": random.choice(["salon", "sypialnia"]),
        "status": "ON" if is_on else "OFF",
        "volume": random.randint(5, 50) if is_on else 0,
        "watch_time_min": random.randint(1, 300) if is_on else 0,
        "timestamp": datetime.now().isoformat()
    }


def generate_ac_event(event_id):
    is_on = random.choice([True, False])

    return {
        "event_id": f"AC_{event_id}",
        "device_type": "air_conditioner",
        "room": random.choice(["salon", "sypialnia"]),
        "status": "ON" if is_on else "OFF",
        "target_temperature": random.randint(18, 26) if is_on else None,
        "working_time_min": random.randint(10, 480) if is_on else 0,
        "timestamp": datetime.now().isoformat()
    }


def generate_washing_machine_event(event_id):
    is_running = random.choice([True, False])

    programs = [
        "cotton",
        "eco",
        "quick",
        "synthetics",
        "delicates"
    ]

    return {
        "event_id": f"WASHER_{event_id}",
        "device_type": "washing_machine",
        "room": "łazienka",
        "status": "RUNNING" if is_running else "IDLE",
        "program": random.choice(programs) if is_running else None,
        "remaining_time_min": random.randint(5, 180) if is_running else 0,
        "timestamp": datetime.now().isoformat()
    }



# ============================================
# GŁÓWNY GENERATOR
# ============================================

def generate_event(event_id):
    generators = [
        generate_light_event,
        generate_fridge_event,
        generate_oven_event,
        generate_stove_event,
        generate_motion_event,
        generate_tv_event,
        generate_ac_event,
        generate_washing_machine_event
    ]

    generator = random.choice(generators)
    return generator(event_id)

    generator = random.choice(generators)
    return generator(event_id)

# ============================================
# PRODUCENT KAFKA
# ============================================

print(f"Uruchamiam producenta Smart Home.")
print(f"Wysyłanie danych do topicu '{TOPIC}'...")

try:
    event_counter = 1

    while True:
        event = generate_event(event_counter)

        producer.send(TOPIC, value=event)

        print(f"Wysłano: {event}")

        event_counter += 1

        time.sleep(random.uniform(0.5, 2.0))

except KeyboardInterrupt:
    print("\nProducent zatrzymany przez użytkownika.")

finally:
    producer.close()