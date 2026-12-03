import pandas as pd

def extract_data(source_path: str, raw_output_path: str = "data/raw/weather_data.csv") -> pd.DataFrame:
    """Baca data cuaca, simpan salinan mentah, kembalikan DataFrame."""
    raise NotImplementedError