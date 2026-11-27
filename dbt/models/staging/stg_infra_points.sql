select infra_id, name, kind, seq, lat, lon
from read_parquet('{{ env_var("CW_DATA_DIR") }}/infra/infra_points.parquet')
