import requests
import json
import time
from google.cloud import pubsub_v1
from datetime import datetime, timezone, timedelta

# Configuration
PROJECT_ID = "gridsync-energy"
TOPIC_ID = "energy-load-topic"
EIA_API_KEY = "EEFbrNJmlEgGlfzPdeNuGkR4GLLjkxh5TOotJCia"

# Get date range for better data availability
today = datetime.now(timezone.utc)
yesterday = today - timedelta(days=1)
week_ago = today - timedelta(days=7)

def create_test_data():
    """Create synthetic test data to ensure we have messages to publish"""
    test_messages = []
    
    # Create 50 test messages with different regions and timestamps
    regions = ["CISO", "PJM", "TVA", "ERCOT", "MISO", "ISO-NE", "NYISO", "SPP"]
    
    for i in range(50):
        # Create timestamps spread over the last 24 hours
        timestamp = yesterday + timedelta(hours=i % 24, minutes=(i * 13) % 60)
        
        message = {
            "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": regions[i % len(regions)],
            "load_mw": 10000 + (i * 200) + (i % 5) * 1000  # Varying load values
        }
        test_messages.append(message)
    
    return test_messages

def fetch_eia_data():
    """Try to fetch real data from EIA API"""
    print("🔍 Attempting to fetch real EIA data...")
    
    # Try multiple approaches to get data
    api_attempts = [
        {
            "url": f"https://api.eia.gov/v2/electricity/rto/region-sub-ba-data/data/?api_key={EIA_API_KEY}&frequency=hourly&data[0]=value&start={yesterday.strftime('%Y-%m-%d')}&end={today.strftime('%Y-%m-%d')}&length=50",
            "description": "Recent hourly data (any region)"
        },
        {
            "url": f"https://api.eia.gov/v2/electricity/rto/region-sub-ba-data/data/?api_key={EIA_API_KEY}&frequency=hourly&data[0]=value&facets[subba][]=CISO&start={week_ago.strftime('%Y-%m-%d')}&end={today.strftime('%Y-%m-%d')}&length=50",
            "description": "CISO data (last week)"
        },
        {
            "url": f"https://api.eia.gov/v2/electricity/rto/region-sub-ba-data/data/?api_key={EIA_API_KEY}&frequency=hourly&data[0]=value&facets[subba][]=PJM&start={week_ago.strftime('%Y-%m-%d')}&end={today.strftime('%Y-%m-%d')}&length=50",
            "description": "PJM data (last week)"
        }
    ]
    
    for attempt in api_attempts:
        try:
            print(f"   Trying: {attempt['description']}")
            response = requests.get(attempt['url'], timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                if "response" in data and "data" in data["response"]:
                    records = data["response"]["data"]
                    if len(records) > 0:
                        print(f"   ✅ Successfully fetched {len(records)} records")
                        return records
                        
        except Exception as e:
            print(f"   ❌ Failed: {e}")
            continue
    
    print("❌ Could not fetch real EIA data, using synthetic data instead")
    return None

def normalize_data(records, is_synthetic=False):
    """Convert raw data to standardized message format"""
    normalized_messages = []
    
    for entry in records:
        try:
            if is_synthetic:
                # Data is already in the right format
                normalized_messages.append(entry)
            else:
                # Convert EIA API format
                from dateutil.parser import parse
                timestamp = entry.get("period") or entry.get("datetime")
                region = entry.get("respondent") or entry.get("subba", "UNKNOWN")
                load_value = entry.get("value")
            if timestamp and load_value is not None:
                try:
                    parsed_ts = parse(timestamp)
                    parsed_ts = parsed_ts.replace(microsecond=0)
                    timestamp = parsed_ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                except Exception as e:
                    print(f"⚠️  Skipping invalid timestamp '{timestamp}': {e}")
                    continue
                message = {
                    "timestamp": timestamp,
                    "region": str(region),
                    "load_mw": float(load_value)
                    }
                normalized_messages.append(message)

                    
        except Exception as e:
            print(f"⚠️  Skipping invalid entry: {entry} | Error: {e}")
            continue
    
    return normalized_messages

def publish_messages(messages):
    """Publish messages to Pub/Sub with proper error handling"""
    print(f"\n📤 Publishing {len(messages)} messages to Pub/Sub...")
    
    # Initialize Pub/Sub client
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
    
    published_count = 0
    failed_count = 0
    
    for i, message in enumerate(messages):
        try:
            # Convert to JSON and encode
            json_message = json.dumps(message, ensure_ascii=True)
            encoded_message = json_message.encode("utf-8")
            
            # Publish with callback for better error handling
            future = publisher.publish(topic_path, encoded_message)
            
            # Wait for publish to complete (for better error tracking)
            try:
                message_id = future.result(timeout=5.0)
                published_count += 1
                print(f"   ✅ [{i+1:2d}/50] Published: {message['timestamp']} | {message['region']} | {message['load_mw']} MW | ID: {message_id}")
            except Exception as e:
                failed_count += 1
                print(f"   ❌ [{i+1:2d}/50] Publish failed: {e}")
            
            # Small delay to avoid rate limiting
            time.sleep(0.1)
            
        except Exception as e:
            failed_count += 1
            print(f"   ❌ [{i+1:2d}/50] Encoding failed: {e}")
    
    print(f"\n📊 Publication Summary:")
    print(f"   ✅ Successfully published: {published_count}")
    print(f"   ❌ Failed: {failed_count}")
    print(f"   📈 Success rate: {(published_count/len(messages)*100):.1f}%")
    
    return published_count

def main():
    print("🚀 Starting Enhanced Data Ingestion Pipeline...")
    print(f"📅 Date range: {yesterday.strftime('%Y-%m-%d')} to {today.strftime('%Y-%m-%d')}")
    
    # Step 1: Try to get real data, fallback to synthetic
    real_data = fetch_eia_data()
    
    if real_data:
        messages = normalize_data(real_data, is_synthetic=False)
        print(f"🌐 Using {len(messages)} real EIA records")
    else:
        synthetic_data = create_test_data()
        messages = normalize_data(synthetic_data, is_synthetic=True)
        print(f"🧪 Using {len(messages)} synthetic test records")
    
    if not messages:
        print("❌ No messages to publish!")
        return
    
    # Step 2: Show sample messages
    print(f"\n📋 Sample messages:")
    for i, msg in enumerate(messages[:3]):
        print(f"   {i+1}. {msg}")
    if len(messages) > 3:
        print(f"   ... and {len(messages)-3} more")
    
    # Step 3: Publish messages
    published_count = publish_messages(messages)
    
    if published_count > 0:
        print(f"\n🎉 Data ingestion completed!")
        print(f"   📨 Published {published_count} messages to topic: {TOPIC_ID}")
        print(f"   ⏳ Messages should be available for processing in ~30 seconds")
        print(f"   🔍 Check Dataflow job logs for processing status")
    else:
        print(f"\n❌ Data ingestion failed - no messages were published")

if __name__ == "__main__":
    main()