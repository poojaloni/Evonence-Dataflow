"""
Windowing Strategies for Streaming Pipeline
"""

from apache_beam import window
from apache_beam.transforms.trigger import (
    AfterWatermark, AfterProcessingTime, AfterCount,
    AccumulationMode, Repeatedly
)
from datetime import timedelta


def create_tumbling_window(window_size_seconds):
    """
    Create fixed-size tumbling windows
    
    Args:
        window_size_seconds: Window duration in seconds
        
    Returns:
        WindowInto transform with tumbling windows
    """
    return window.FixedWindows(window_size_seconds)


def create_sliding_window(window_size_seconds, slide_seconds):
    """
    Create overlapping sliding windows
    
    Args:
        window_size_seconds: Window duration in seconds
        slide_seconds: Slide interval in seconds
        
    Returns:
        WindowInto transform with sliding windows
    """
    return window.SlidingWindows(window_size_seconds, slide_seconds)


def create_session_window(gap_seconds):
    """
    Create session windows with inactivity gap
    
    Args:
        gap_seconds: Session gap duration in seconds
        
    Returns:
        WindowInto transform with session windows
    """
    return window.Sessions(gap_seconds)


def create_tumbling_with_early_trigger(window_size_seconds, early_trigger_seconds=10):
    """
    Tumbling window with early firing for low-latency results
    
    Args:
        window_size_seconds: Window duration
        early_trigger_seconds: Early trigger interval
        
    Returns:
        WindowInto transform with early triggers
    """
    return window.FixedWindows(
        window_size_seconds,
        trigger=Repeatedly(
            AfterProcessingTime(early_trigger_seconds)
        ),
        accumulation_mode=AccumulationMode.ACCUMULATING
    )


def create_session_with_allowed_lateness(gap_seconds, allowed_lateness_seconds=300):
    """
    Session window with allowed lateness for handling late data
    
    Args:
        gap_seconds: Session gap duration
        allowed_lateness_seconds: How late data can arrive
        
    Returns:
        WindowInto transform with lateness handling
    """
    return window.Sessions(
        gap_seconds,
        trigger=AfterWatermark(
            early=AfterProcessingTime(10),
            late=AfterCount(1)
        ),
        accumulation_mode=AccumulationMode.DISCARDING_FIRED_PANES,
        allowed_lateness=allowed_lateness_seconds
    )


def create_global_window_with_trigger(trigger_seconds=60):
    """
    Global window with periodic triggers
    
    Args:
        trigger_seconds: Trigger interval in seconds
        
    Returns:
        WindowInto transform with global window
    """
    return window.GlobalWindows(
        trigger=Repeatedly(
            AfterProcessingTime(trigger_seconds)
        ),
        accumulation_mode=AccumulationMode.DISCARDING_FIRED_PANES
    )


# Window configuration presets
WINDOW_CONFIGS = {
    'realtime_metrics': {
        'type': 'tumbling',
        'size': 60,  # 1 minute
        'description': 'Real-time metrics aggregation'
    },
    'sliding_analytics': {
        'type': 'sliding',
        'size': 300,  # 5 minutes
        'slide': 60,  # 1 minute
        'description': 'Overlapping window analytics'
    },
    'user_sessions': {
        'type': 'session',
        'gap': 600,  # 10 minutes
        'description': 'User session tracking'
    },
    'low_latency': {
        'type': 'tumbling_early',
        'size': 60,
        'early_trigger': 10,
        'description': 'Low-latency with early firing'
    }
}


def get_window_config(config_name):
    """
    Get predefined window configuration
    
    Args:
        config_name: Name of the configuration
        
    Returns:
        Window configuration dict
    """
    return WINDOW_CONFIGS.get(config_name, WINDOW_CONFIGS['realtime_metrics'])
