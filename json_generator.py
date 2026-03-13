import json
import random

descriptions = ["Customer asked about internet speed",
                "Customer complained about billing",
                "Technical issue with login",
                "Inquiry about new internet plans",
                "Call dropped mid-conversation",
                "Successful sales pitch"]

for call_id in range(1, 51):
    data = {
        "call_id": call_id,
        "duration_sec": random.randint(30, 600),
        "short_description": random.choice(descriptions),
    }
    with open(f'/Users/ksyusha/Documents/call_data/call_{call_id}.json', 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=4, ensure_ascii=False)
