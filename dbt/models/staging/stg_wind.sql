select grid_lat, grid_lon, hour::timestamp as hour, wind_ms, gust_ms
from read_parquet('{{ env_var("CW_DATA_DIR") }}/weather/wind.parquet')
