
import os
import pandas as pd


def extract_data(
    source_path: str,
    raw_output_path: str = "data/raw/raw_weather.csv"
) -> pd.DataFrame:
    """Membaca dataset cuaca dan menyimpan salinan data mentah."""

    try:
        if not os.path.exists(source_path):
            raise FileNotFoundError(
                f"File sumber tidak ditemukan: {source_path}"
            )

        df = pd.read_csv(source_path)

        if df.empty:
            raise ValueError("Dataset cuaca kosong.")

        os.makedirs(
            os.path.dirname(raw_output_path) or ".",
            exist_ok=True
        )

        df.to_csv(raw_output_path, index=False)

        print(f"Extract berhasil: {len(df)} baris data")
        print(f"Raw data tersimpan di: {raw_output_path}")

        return df

    except Exception as e:
        print(f"Extract gagal: {e}")
        raise
