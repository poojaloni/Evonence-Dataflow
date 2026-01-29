"""
Realistic E-Commerce Event Generator
Publishes events to Pub/Sub for testing the streaming pipeline
"""

import json
import random
import time
import argparse
from datetime import datetime, timedelta
from google.cloud import pubsub_v1
import uuid


class EventGenerator:
    """Generate realistic e-commerce events"""
    
    EVENT_TYPES = ['view', 'click', 'add_to_cart', 'purchase']
    
    PRODUCTS = [
        {'id': 'prod_001', 'name': 'Laptop Pro 15"', 'price': 1299.99, 'category': 'Electronics'},
        {'id': 'prod_002', 'name': 'Wireless Mouse', 'price': 29.99, 'category': 'Accessories'},
        {'id': 'prod_003', 'name': 'USB-C Cable', 'price': 12.99, 'category': 'Accessories'},
        {'id': 'prod_004', 'name': 'External SSD 1TB', 'price': 149.99, 'category': 'Storage'},
        {'id': 'prod_005', 'name': 'Mechanical Keyboard', 'price': 89.99, 'category': 'Accessories'},
        {'id': 'prod_006', 'name': '27" Monitor', 'price': 299.99, 'category': 'Electronics'},
        {'id': 'prod_007', 'name': 'Webcam HD', 'price': 79.99, 'category': 'Electronics'},
        {'id': 'prod_008', 'name': 'Laptop Stand', 'price': 34.99, 'category': 'Accessories'},
        {'id': 'prod_009', 'name': 'Wireless Headphones', 'price': 199.99, 'category': 'Audio'},
        {'id': 'prod_010', 'name': 'Phone Charger', 'price': 19.99, 'category': 'Accessories'},
    ]
    
    def __init__(self, project_id, topic_name):
        self.project_id = project_id
        self.topic_name = topic_name
        self.publisher = pubsub_v1.PublisherClient()
        self.topic_path = self.publisher.topic_path(project_id, topic_name)
        self.user_sessions = {}  # Track active user sessions
    
    def generate_event(self, user_id=None, session_id=None):
        """Generate a single realistic event"""
        
        # Generate or use existing user/session
        if not user_id:
            user_id = f"user_{random.randint(1000, 9999)}"
        
        if not session_id:
            session_id = self.user_sessions.get(user_id)
            if not session_id or random.random() < 0.1:  # 10% chance of new session
                session_id = f"sess_{uuid.uuid4().hex[:12]}"
                self.user_sessions[user_id] = session_id
        
        # Select product
        product = random.choice(self.PRODUCTS)
        
        # Determine event type (weighted probabilities)
        event_type = random.choices(
            self.EVENT_TYPES,
            weights=[40, 30, 20, 10],  # view > click > add_to_cart > purchase
            k=1
        )[0]
        
        # Generate event
        event = {
            'event_id': f"evt_{uuid.uuid4().hex}",
            'event_type': event_type,
            'user_id': user_id,
            'product_id': product['id'],
            'product_name': product['name'],
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'session_id': session_id,
            'ip_address': f"192.168.{random.randint(1, 255)}.{random.randint(1, 255)}",
            'user_agent': 'Mozilla/5.0 (compatible; EventGenerator/1.0)',
            'metadata': {
                'source': random.choice(['web', 'mobile_app', 'tablet']),
                'version': '2.1.0'
            }
        }
        
        # Add purchase-specific fields
        if event_type == 'purchase':
            quantity = random.randint(1, 5)
            event['quantity'] = quantity
            event['amount'] = round(product['price'] * quantity, 2)
        elif event_type == 'add_to_cart':
            event['quantity'] = random.randint(1, 3)
        
        return event
    
    def generate_fraud_pattern(self):
        """Generate events that trigger fraud detection"""
        user_id = f"fraud_user_{random.randint(1, 100)}"
        session_id = f"fraud_sess_{uuid.uuid4().hex[:12]}"
        
        # Pattern 1: High velocity (many events quickly)
        events = []
        for _ in range(15):  # Generate 15 events rapidly
            event = self.generate_event(user_id, session_id)
            events.append(event)
        
        # Pattern 2: High-value purchase
        high_value_event = self.generate_event(user_id, session_id)
        high_value_event['event_type'] = 'purchase'
        high_value_event['amount'] = 15000.0  # Exceeds threshold
        high_value_event['quantity'] = 1
        events.append(high_value_event)
        
        return events
    
    def publish_event(self, event):
        """Publish event to Pub/Sub"""
        try:
            message_data = json.dumps(event).encode('utf-8')
            future = self.publisher.publish(
                self.topic_path,
                message_data,
                timestamp=event['timestamp']
            )
            future.result()  # Wait for publish to complete
            return True
        except Exception as e:
            print(f"Error publishing event: {e}")
            return False
    
    def run(self, rate=10, duration=None, include_fraud=False):
        """
        Run event generator
        
        Args:
            rate: Events per second
            duration: Duration in seconds (None for infinite)
            include_fraud: Include fraud patterns
        """
        print(f"Starting event generator...")
        print(f"  Project: {self.project_id}")
        print(f"  Topic: {self.topic_name}")
        print(f"  Rate: {rate} events/second")
        print(f"  Duration: {duration or 'infinite'} seconds")
        print(f"  Fraud patterns: {'enabled' if include_fraud else 'disabled'}")
        print()
        
        start_time = time.time()
        event_count = 0
        fraud_count = 0
        
        try:
            while True:
                # Check duration
                if duration and (time.time() - start_time) > duration:
                    break
                
                # Generate and publish events
                for _ in range(rate):
                    # Occasionally inject fraud patterns
                    if include_fraud and random.random() < 0.05:  # 5% chance
                        fraud_events = self.generate_fraud_pattern()
                        for fraud_event in fraud_events:
                            if self.publish_event(fraud_event):
                                fraud_count += 1
                    else:
                        event = self.generate_event()
                        if self.publish_event(event):
                            event_count += 1
                
                # Progress update
                if event_count % 100 == 0:
                    elapsed = time.time() - start_time
                    actual_rate = event_count / elapsed if elapsed > 0 else 0
                    print(f"Published {event_count} events ({fraud_count} fraud) | "
                          f"Rate: {actual_rate:.1f} events/sec | "
                          f"Elapsed: {elapsed:.1f}s")
                
                # Sleep to maintain rate
                time.sleep(1)
        
        except KeyboardInterrupt:
            print("\nStopping event generator...")
        
        finally:
            elapsed = time.time() - start_time
            print(f"\nGeneration complete!")
            print(f"  Total events: {event_count}")
            print(f"  Fraud events: {fraud_count}")
            print(f"  Duration: {elapsed:.1f}s")
            print(f"  Average rate: {event_count/elapsed:.1f} events/sec")


def main():
    parser = argparse.ArgumentParser(description='E-Commerce Event Generator')
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--topic', default='ecommerce-events', help='Pub/Sub topic name')
    parser.add_argument('--rate', type=int, default=10, help='Events per second')
    parser.add_argument('--duration', type=int, help='Duration in seconds')
    parser.add_argument('--fraud', action='store_true', help='Include fraud patterns')
    
    args = parser.parse_args()
    
    generator = EventGenerator(args.project, args.topic)
    generator.run(
        rate=args.rate,
        duration=args.duration,
        include_fraud=args.fraud
    )


if __name__ == '__main__':
    main()
