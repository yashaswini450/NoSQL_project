"""Configurable bounds for native commands; larger workloads can raise them."""
import math
import os


def command_timeout(variable, default):
    try:
        seconds = float(os.environ.get(variable, default))
    except ValueError as error:
        raise ValueError(f"{variable} must be a positive number of seconds") from error
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"{variable} must be a positive finite number of seconds")
    return seconds
