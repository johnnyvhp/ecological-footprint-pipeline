import pandas as pd

COLUMN_RENAME = {
    "countryCode": "country_code",
    "countryName": "country_name",
    "shortName": "short_name",
    "isoa2": "iso_a2",
    "cropLand": "crop_land",
    "grazingLand": "grazing_land",
    "forestLand": "forest_land",
    "fishingGround": "fishing_ground",
    "builtupLand": "builtup_land",
}

def transform_footprint(records):
    df = pd.DataFrame(records)
    df = df.rename(columns=COLUMN_RENAME)
    df["year"] = df["year"].astype(int)
    return df


def transform_types(records):
    return pd.DataFrame(records)
