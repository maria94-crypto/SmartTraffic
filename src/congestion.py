
import json
import os

# Charger les seuils de congestion
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
THRESHOLDS_PATH = os.path.join(BASE_DIR, "models", "thresholds.json")

with open(THRESHOLDS_PATH, "r") as f:
    thresholds = json.load(f)

Q25 = thresholds["Q25"]
Q75 = thresholds["Q75"]
Q90 = thresholds["Q90"]


def detect_congestion(volume):
    """
    Detect congestion level based on traffic volume.
    """
    if volume is None:
        return "Unknown"

    if volume < Q25:
        return "Low"
    elif volume < Q75:
        return "Moderate"
    elif volume < Q90:
        return "High"
    else:
        return "Very High"


def generate_alert(level, date_time=None, location="Unknown"):
    """
    Generate an alert message based on congestion level.
    """
    messages = {
        "Low": "Volume faible. Risque estimé faible.",
        "Moderate": "Risque estimé modéré.",
        "High": "Risque estimé élevé. Volume supérieur ou égal à Q75.",
        "Very High": "Risque estimé très élevé. Volume supérieur ou égal à Q90."
    }

    return {
        "level": level,
        "date_time": str(date_time) if date_time else None,
        "location": location,
        "message": messages.get(level, "Unknown congestion level.")
    }
