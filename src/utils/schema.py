"""
BigQuery Table Schemas
"""


def get_bigquery_schemas():
    """
    Get all BigQuery table schemas for the pipeline
    
    Returns:
        Dict of table schemas
    """
    return {
        'realtime_metrics': {
            'fields': [
                {'name': 'window_start', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'window_end', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'total_events', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'total_revenue', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                {'name': 'active_users', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'avg_order_value', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                {'name': 'events_by_type', 'type': 'STRING', 'mode': 'NULLABLE'},  # JSON string
            ]
        },
        
        'user_sessions': {
            'fields': [
                {'name': 'session_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'user_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'session_start', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'session_end', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'duration_seconds', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'event_count', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'total_value', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                {'name': 'converted', 'type': 'BOOLEAN', 'mode': 'REQUIRED'},
            ]
        },
        
        'fraud_alerts': {
            'fields': [
                {'name': 'alert_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'user_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'alert_type', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'severity', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'alert_time', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'details', 'type': 'STRING', 'mode': 'NULLABLE'},  # JSON string
                {'name': 'event_ids', 'type': 'STRING', 'mode': 'REPEATED'},
            ]
        },
        
        'sliding_analytics': {
            'fields': [
                {'name': 'window_timestamp', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'event_count', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'revenue_trend', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                {'name': 'user_count', 'type': 'INTEGER', 'mode': 'REQUIRED'},
            ]
        },
        
        'dead_letter': {
            'fields': [
                {'name': 'error_type', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'error_message', 'type': 'STRING', 'mode': 'NULLABLE'},
                {'name': 'failed_event', 'type': 'STRING', 'mode': 'NULLABLE'},  # JSON string
                {'name': 'timestamp', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'retry_count', 'type': 'INTEGER', 'mode': 'NULLABLE'},
            ]
        }
    }


def get_table_schema(table_name):
    """
    Get schema for a specific table
    
    Args:
        table_name: Name of the table
        
    Returns:
        Table schema dict
    """
    schemas = get_bigquery_schemas()
    return schemas.get(table_name)
