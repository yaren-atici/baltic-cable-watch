import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DATA_DIR = Path(os.getenv("CW_DATA_DIR", PROJECT_ROOT / "data"))
os.environ["CW_DATA_DIR"] = str(DATA_DIR)  # dbt reads it too
BRONZE_DIR = DATA_DIR / "bronze" / "messages"  # delta table
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
INFRA_DIR = DATA_DIR / "infra"
WEATHER_DIR = DATA_DIR / "weather"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"
WAREHOUSE_PATH = DATA_DIR / "warehouse.duckdb"
DBT_DIR = PROJECT_ROOT / "dbt"

AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"
AISSTREAM_API_KEY = os.getenv("AISSTREAM_API_KEY", "")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
KAFKA_TOPIC = "ais-raw"

# lat_min, lon_min, lat_max, lon_max
BBOX = (53.5, 9.5, 66.0, 30.5)  # everything, used for cables and ports

# one rectangle also covers the Norwegian coast, so vessels are filtered with three smaller ones
BALTIC_BOXES = [
    (54.0, 9.5, 58.0, 13.0),   # Danish straits and Kattegat
    (53.5, 12.0, 60.8, 30.5),  # main Baltic and Gulf of Finland
    (60.0, 16.5, 66.0, 26.0),  # Gulf of Bothnia
]

# how many hours of positions the gold layer looks at
LOOKBACK_HOURS = int(os.getenv("CW_LOOKBACK_HOURS", "72"))


def set_data_dir(path):
    # used by the demo so test data never mixes with live data
    global DATA_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, INFRA_DIR, WEATHER_DIR, CHECKPOINT_DIR, WAREHOUSE_PATH
    DATA_DIR = Path(path)
    BRONZE_DIR = DATA_DIR / "bronze" / "messages"
    SILVER_DIR = DATA_DIR / "silver"
    GOLD_DIR = DATA_DIR / "gold"
    INFRA_DIR = DATA_DIR / "infra"
    WEATHER_DIR = DATA_DIR / "weather"
    CHECKPOINT_DIR = DATA_DIR / "checkpoints"
    WAREHOUSE_PATH = DATA_DIR / "warehouse.duckdb"
    os.environ["CW_DATA_DIR"] = str(DATA_DIR)


POSITION_TYPES = ["PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport"]
STATIC_TYPES = ["ShipStaticData", "StaticDataReport"]
