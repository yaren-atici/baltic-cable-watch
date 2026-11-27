import shutil

import pytest

from cablewatch import config


@pytest.fixture
def data_dir(tmp_path):
    old = config.DATA_DIR
    config.set_data_dir(tmp_path)
    yield tmp_path
    config.set_data_dir(old)


@pytest.fixture(scope="session")
def spark():
    if shutil.which("java") is None:
        pytest.skip("spark needs java")
    from cablewatch.spark import get_spark

    try:
        session = get_spark("cablewatch-tests")
    except Exception as e:
        # the delta and kafka jars come from maven, no internet means no spark tests
        pytest.skip(f"spark with delta could not start: {e}")
    yield session
    session.stop()
