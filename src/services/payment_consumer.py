#!/usr/bin/env python3
"""
Payment Consumer - Kafka consumer for processing payment events
"""

import json
import logging
import os
import sys
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class PaymentConsumer:
    def __init__(self, bootstrap_servers=None, topic='payments', group_id='payment-consumer-group'):
        """
        Initialize the payment consumer
        
        Args:
            bootstrap_servers (str): Kafka bootstrap servers
            topic (str): Topic to consume from
            group_id (str): Consumer group ID
        """
        self.bootstrap_servers = bootstrap_servers or os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.topic = topic
        self.group_id = group_id
        self.consumer = None
        
    def connect(self):
        """Establish connection to Kafka"""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id=self.group_id,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None,
                key_deserializer=lambda x: x.decode('utf-8') if x else None
            )
            logger.info(f"Connected to Kafka at {self.bootstrap_servers}")
            logger.info(f"Subscribed to topic: {self.topic}")
            logger.info(f"Consumer group: {self.group_id}")
            return True
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False
            
    def process_payment(self, payment_data):
        """
        Process a payment event
        
        Args:
            payment_data (dict): Payment data from Kafka message
        """
        try:
            # Extract payment information
            payment_id = payment_data.get('payment_id', 'N/A')
            customer_id = payment_data.get('customer_id', 'N/A')
            amount = payment_data.get('amount', 0)
            currency = payment_data.get('currency', 'USD')
            status = payment_data.get('status', 'pending')
            timestamp = payment_data.get('timestamp', 'N/A')
            
            logger.info(f"Processing payment {payment_id}:")
            logger.info(f"  Customer: {customer_id}")
            logger.info(f"  Amount: {amount} {currency}")
            logger.info(f"  Status: {status}")
            logger.info(f"  Timestamp: {timestamp}")
            
            # Add your payment processing logic here
            # For example: validate payment, update database, send notifications, etc.
            
            return True
        except Exception as e:
            logger.error(f"Error processing payment: {e}")
            return False
            
    def start_consuming(self):
        """Start consuming messages from Kafka"""
        if not self.consumer:
            logger.error("Consumer not connected. Call connect() first.")
            return
            
        logger.info("Starting to consume messages...")
        logger.info("Press Ctrl+C to stop")
        
        try:
            for message in self.consumer:
                logger.info(f"Received message at offset {message.offset}")
                logger.info(f"  Key: {message.key}")
                logger.info(f"  Partition: {message.partition}")
                
                if message.value:
                    self.process_payment(message.value)
                else:
                    logger.warning("Received empty message")
                    
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        except Exception as e:
            logger.error(f"Error consuming messages: {e}")
        finally:
            self.close()
            
    def close(self):
        """Close the consumer connection"""
        if self.consumer:
            logger.info("Closing consumer connection...")
            self.consumer.close()
            logger.info("Consumer closed")

def main():
    """
    Main entry point for the payment consumer
    """
    # Get configuration from environment variables
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = os.getenv('KAFKA_PAYMENT_TOPIC', 'payments')
    group_id = os.getenv('KAFKA_CONSUMER_GROUP', 'payment-consumer-group')
    
    logger.info("=" * 60)
    logger.info("Payment Consumer Starting")
    logger.info("=" * 60)
    logger.info(f"Kafka Servers: {bootstrap_servers}")
    logger.info(f"Topic: {topic}")
    logger.info(f"Consumer Group: {group_id}")
    logger.info("=" * 60)
    
    # Create and start consumer
    consumer = PaymentConsumer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id=group_id
    )
    
    if consumer.connect():
        consumer.start_consuming()
    else:
        logger.error("Failed to start consumer")
        sys.exit(1)

if __name__ == "__main__":
    main()
