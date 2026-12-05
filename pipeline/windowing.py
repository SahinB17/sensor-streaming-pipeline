def classify(event_ts, max_seen, window_size, allowed_lateness):
    """Return the UTC window start and whether its deadline has passed."""
    start = event_ts - event_ts % window_size
    late = max_seen is not None and max_seen >= start + window_size + allowed_lateness
    return start, late
