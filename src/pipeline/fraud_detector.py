"""
Stateful Fraud Detection using DoFn State and Timers
"""

import apache_beam as beam
from apache_beam.transforms.userstate import (
    ReadModifyWriteStateSpec, CombiningValueStateSpec, BagStateSpec
)
from apache_beam.transforms import userstate
from datetime import datetime, timedelta
import logging
import json


class FraudDetector(beam.DoFn):
    """
    Stateful fraud detection using user state
    Tracks user behavior patterns and detects anomalies
    """
    
    # State specifications
    EVENT_COUNT_STATE = ReadModifyWriteStateSpec('event_count', beam.coders.VarIntCoder())
    PURCHASE_AMOUNT_STATE = ReadModifyWriteStateSpec('purchase_amount', beam.coders.FloatCoder())
    LAST_EVENT_TIME_STATE = ReadModifyWriteStateSpec('last_event_time', beam.coders.StrUtf8Coder())
    EVENT_HISTORY_STATE = BagStateSpec('event_history', beam.coders.StrUtf8Coder())
    
    # Fraud detection thresholds
    MAX_EVENTS_PER_MINUTE = 50
    MAX_PURCHASE_AMOUNT = 10000.0
    VELOCITY_THRESHOLD = 10  # events in 10 seconds
    
    def process(self, element, 
                event_count_state=beam.DoFn.StateParam(EVENT_COUNT_STATE),
                purchase_amount_state=beam.DoFn.StateParam(PURCHASE_AMOUNT_STATE),
                last_event_time_state=beam.DoFn.StateParam(LAST_EVENT_TIME_STATE),
                event_history_state=beam.DoFn.StateParam(EVENT_HISTORY_STATE)):
        """
        Process event and detect fraud patterns
        
        Args:
            element: Tuple of (user_id, event)
            *_state: State parameters for tracking user behavior
        """
        try:
            user_id, event = element
            current_time = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00'))
            
            # Read current state
            event_count = event_count_state.read() or 0
            total_purchase_amount = purchase_amount_state.read() or 0.0
            last_event_time_str = last_event_time_state.read()
            
            # Increment event count
            event_count += 1
            event_count_state.write(event_count)
            
            # Update purchase amount
            if event['event_type'] == 'purchase':
                amount = event.get('amount', 0)
                total_purchase_amount += amount
                purchase_amount_state.write(total_purchase_amount)
            
            # Check velocity (events per time window)
            velocity_alert = False
            if last_event_time_str:
                last_event_time = datetime.fromisoformat(last_event_time_str)
                time_diff = (current_time - last_event_time).total_seconds()
                
                if time_diff < 10 and event_count > self.VELOCITY_THRESHOLD:
                    velocity_alert = True
            
            # Update last event time
            last_event_time_state.write(current_time.isoformat())
            
            # Add to event history
            event_history_state.add(json.dumps({
                'event_id': event['event_id'],
                'event_type': event['event_type'],
                'timestamp': event['timestamp'],
                'amount': event.get('amount', 0)
            }))
            
            # Fraud detection logic
            alerts = []
            
            # 1. High velocity check
            if velocity_alert:
                alerts.append({
                    'alert_type': 'HIGH_VELOCITY',
                    'severity': 'HIGH',
                    'details': f'User {user_id} generated {event_count} events in < 10 seconds'
                })
            
            # 2. High purchase amount check
            if event['event_type'] == 'purchase':
                amount = event.get('amount', 0)
                if amount > self.MAX_PURCHASE_AMOUNT:
                    alerts.append({
                        'alert_type': 'HIGH_AMOUNT',
                        'severity': 'HIGH',
                        'details': f'Purchase amount ${amount} exceeds threshold ${self.MAX_PURCHASE_AMOUNT}'
                    })
            
            # 3. Unusual pattern check (multiple high-value purchases)
            if total_purchase_amount > 50000:
                alerts.append({
                    'alert_type': 'CUMULATIVE_HIGH_AMOUNT',
                    'severity': 'MEDIUM',
                    'details': f'Total purchases ${total_purchase_amount} exceeds normal threshold'
                })
            
            # 4. Rapid purchase pattern
            if event_count > self.MAX_EVENTS_PER_MINUTE:
                alerts.append({
                    'alert_type': 'EXCESSIVE_ACTIVITY',
                    'severity': 'MEDIUM',
                    'details': f'User has {event_count} total events'
                })
            
            # Generate fraud alerts
            for alert in alerts:
                fraud_alert = {
                    'alert_id': f"alert_{user_id}_{current_time.timestamp()}",
                    'user_id': user_id,
                    'alert_type': alert['alert_type'],
                    'severity': alert['severity'],
                    'alert_time': current_time.isoformat(),
                    'details': json.dumps({
                        'description': alert['details'],
                        'event_count': event_count,
                        'total_purchase_amount': total_purchase_amount,
                        'triggering_event': event['event_id']
                    }),
                    'event_ids': [event['event_id']]
                }
                
                yield fraud_alert
                
                logging.warning(f"Fraud alert: {alert['alert_type']} for user {user_id}")
        
        except Exception as e:
            logging.error(f"Error in fraud detection: {e}")


class SessionFraudDetector(beam.DoFn):
    """
    Session-based fraud detection
    Analyzes complete user sessions for fraud patterns
    """
    
    def process(self, element):
        """
        Analyze user session for fraud patterns
        
        Args:
            element: Tuple of (session_id, events)
        """
        try:
            session_id, events = element
            events_list = list(events)
            
            if not events_list:
                return
            
            user_id = events_list[0].get('user_id')
            
            # Session metrics
            total_events = len(events_list)
            purchase_events = [e for e in events_list if e.get('event_type') == 'purchase']
            total_purchase_amount = sum(e.get('amount', 0) for e in purchase_events)
            
            # Session duration
            timestamps = [datetime.fromisoformat(e['timestamp'].replace('Z', '+00:00')) 
                         for e in events_list]
            session_duration = (max(timestamps) - min(timestamps)).total_seconds()
            
            # Fraud patterns
            alerts = []
            
            # 1. Too many purchases in short time
            if len(purchase_events) > 5 and session_duration < 60:
                alerts.append({
                    'alert_type': 'RAPID_PURCHASES',
                    'severity': 'HIGH',
                    'details': f'{len(purchase_events)} purchases in {session_duration}s'
                })
            
            # 2. High session value
            if total_purchase_amount > 20000:
                alerts.append({
                    'alert_type': 'HIGH_SESSION_VALUE',
                    'severity': 'MEDIUM',
                    'details': f'Session total: ${total_purchase_amount}'
                })
            
            # 3. Unusual conversion rate
            if total_events > 0:
                conversion_rate = len(purchase_events) / total_events
                if conversion_rate > 0.8:  # 80% conversion is suspicious
                    alerts.append({
                        'alert_type': 'HIGH_CONVERSION',
                        'severity': 'MEDIUM',
                        'details': f'Conversion rate: {conversion_rate:.2%}'
                    })
            
            # Generate alerts
            for alert in alerts:
                yield {
                    'alert_id': f"session_alert_{session_id}_{datetime.utcnow().timestamp()}",
                    'user_id': user_id,
                    'alert_type': alert['alert_type'],
                    'severity': alert['severity'],
                    'alert_time': datetime.utcnow().isoformat(),
                    'details': json.dumps({
                        'description': alert['details'],
                        'session_id': session_id,
                        'total_events': total_events,
                        'purchase_count': len(purchase_events),
                        'total_amount': total_purchase_amount
                    }),
                    'event_ids': [e['event_id'] for e in events_list]
                }
        
        except Exception as e:
            logging.error(f"Error in session fraud detection: {e}")
