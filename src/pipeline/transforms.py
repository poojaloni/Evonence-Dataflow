"""
Custom DoFn Transformations for Streaming Pipeline
"""

import apache_beam as beam
import json
import logging
from datetime import datetime
from typing import Dict, Any, Optional


class ParseEvent(beam.DoFn):
    """Parse JSON events from Pub/Sub"""
    
    def process(self, element):
        try:
            # Extract message data
            if hasattr(element, 'data'):
                data = element.data.decode('utf-8')
            else:
                data = element
            
            # Parse JSON
            event = json.loads(data)
            
            # Add processing metadata
            event['_processing_time'] = datetime.utcnow().isoformat()
            
            yield event
            
        except json.JSONDecodeError as e:
            logging.error(f"JSON parse error: {e}, Data: {element}")
            yield beam.pvalue.TaggedOutput('parse_errors', {
                'error': 'json_decode_error',
                'data': str(element),
                'timestamp': datetime.utcnow().isoformat()
            })
        except Exception as e:
            logging.error(f"Unexpected error in ParseEvent: {e}")


class ValidateEvent(beam.DoFn):
    """Validate event schema and data quality"""
    
    REQUIRED_FIELDS = [
        'event_id', 'event_type', 'user_id', 'timestamp'
    ]
    
    VALID_EVENT_TYPES = ['purchase', 'view', 'click', 'add_to_cart']
    
    def process(self, element):
        try:
            # Check required fields
            missing_fields = [f for f in self.REQUIRED_FIELDS if f not in element]
            if missing_fields:
                yield beam.pvalue.TaggedOutput('invalid', {
                    'error': 'missing_fields',
                    'missing': missing_fields,
                    'event': element
                })
                return
            
            # Validate event type
            if element['event_type'] not in self.VALID_EVENT_TYPES:
                yield beam.pvalue.TaggedOutput('invalid', {
                    'error': 'invalid_event_type',
                    'event_type': element['event_type'],
                    'event': element
                })
                return
            
            # Validate timestamp
            try:
                datetime.fromisoformat(element['timestamp'].replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                yield beam.pvalue.TaggedOutput('invalid', {
                    'error': 'invalid_timestamp',
                    'timestamp': element.get('timestamp'),
                    'event': element
                })
                return
            
            # Validate amount for purchase events
            if element['event_type'] == 'purchase':
                if 'amount' not in element or element['amount'] <= 0:
                    yield beam.pvalue.TaggedOutput('invalid', {
                        'error': 'invalid_amount',
                        'amount': element.get('amount'),
                        'event': element
                    })
                    return
            
            # Event is valid
            yield element
            
        except Exception as e:
            logging.error(f"Validation error: {e}")
            yield beam.pvalue.TaggedOutput('invalid', {
                'error': 'validation_exception',
                'exception': str(e),
                'event': element
            })


class EnrichWithProductData(beam.DoFn):
    """Enrich events with product catalog data using side inputs"""
    
    def process(self, element, product_catalog):
        try:
            product_id = element.get('product_id')
            
            if product_id and product_id in product_catalog:
                product_info = product_catalog[product_id]
                element['product_category'] = product_info.get('category')
                element['product_price'] = product_info.get('price')
                element['product_brand'] = product_info.get('brand')
            
            yield element
            
        except Exception as e:
            logging.error(f"Enrichment error: {e}")
            yield element  # Return original if enrichment fails


class CalculateMetrics(beam.DoFn):
    """Calculate metrics from events"""
    
    def process(self, element):
        try:
            metrics = {
                'event_id': element['event_id'],
                'event_type': element['event_type'],
                'user_id': element['user_id'],
                'timestamp': element['timestamp'],
                'amount': element.get('amount', 0),
                'quantity': element.get('quantity', 1)
            }
            
            # Add derived metrics
            if element['event_type'] == 'purchase':
                metrics['is_purchase'] = True
                metrics['revenue'] = element.get('amount', 0)
            else:
                metrics['is_purchase'] = False
                metrics['revenue'] = 0
            
            yield metrics
            
        except Exception as e:
            logging.error(f"Metrics calculation error: {e}")


class FormatForBigQuery(beam.DoFn):
    """Format events for BigQuery insertion"""
    
    def process(self, element):
        try:
            # Ensure all fields are properly typed for BigQuery
            formatted = {
                'event_id': str(element.get('event_id', '')),
                'event_type': str(element.get('event_type', '')),
                'user_id': str(element.get('user_id', '')),
                'product_id': str(element.get('product_id', '')),
                'timestamp': element.get('timestamp'),
                'amount': float(element.get('amount', 0)),
                'quantity': int(element.get('quantity', 1)),
                'session_id': str(element.get('session_id', '')),
                'processing_time': element.get('_processing_time', datetime.utcnow().isoformat())
            }
            
            # Add optional fields if present
            if 'product_category' in element:
                formatted['product_category'] = str(element['product_category'])
            if 'product_brand' in element:
                formatted['product_brand'] = str(element['product_brand'])
            
            yield formatted
            
        except Exception as e:
            logging.error(f"BigQuery formatting error: {e}")


class AggregateMetrics(beam.CombineFn):
    """Combine function for aggregating metrics"""
    
    def create_accumulator(self):
        return {
            'count': 0,
            'revenue': 0.0,
            'users': set(),
            'events_by_type': {}
        }
    
    def add_input(self, accumulator, element):
        accumulator['count'] += 1
        accumulator['revenue'] += element.get('amount', 0)
        accumulator['users'].add(element.get('user_id'))
        
        event_type = element.get('event_type', 'unknown')
        accumulator['events_by_type'][event_type] = \
            accumulator['events_by_type'].get(event_type, 0) + 1
        
        return accumulator
    
    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        
        for acc in accumulators:
            merged['count'] += acc['count']
            merged['revenue'] += acc['revenue']
            merged['users'].update(acc['users'])
            
            for event_type, count in acc['events_by_type'].items():
                merged['events_by_type'][event_type] = \
                    merged['events_by_type'].get(event_type, 0) + count
        
        return merged
    
    def extract_output(self, accumulator):
        return {
            'total_events': accumulator['count'],
            'total_revenue': round(accumulator['revenue'], 2),
            'unique_users': len(accumulator['users']),
            'avg_revenue_per_event': round(
                accumulator['revenue'] / accumulator['count'] 
                if accumulator['count'] > 0 else 0, 2
            ),
            'events_by_type': accumulator['events_by_type']
        }
