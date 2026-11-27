select infra_id, name, kind, source
from read_parquet('{{ env_var("CW_DATA_DIR") }}/infra/infra_lines.parquet')
