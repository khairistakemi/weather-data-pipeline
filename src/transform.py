import pandas as pd

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """NaN, duplikat, tipe data, satuan, outlier."""
    raise NotImplementedError

def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Filter, sort, kolom kategori, agregasi."""
    raise NotImplementedError