select port_id, name, lat, lon
from read_parquet('{{ env_var("CW_DATA_DIR") }}/infra/ports.parquet')
