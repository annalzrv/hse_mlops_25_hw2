import pandas as pd
import numpy as np
import json
import logging
from geopy.distance import great_circle

logger = logging.getLogger(__name__)

ENCODINGS_PATH = './encodings/feature_encodings.json'
CATEGORICAL_COLS = ['gender', 'merch', 'cat_id', 'one_city', 'us_state', 'jobs']
CONTINUOUS_COLS = ['amount', 'population_city', 'distance']
DROP_COLS = ['name_1', 'name_2', 'street', 'post_code']


def load_encodings():
    logger.info('Loading feature encodings from %s', ENCODINGS_PATH)
    with open(ENCODINGS_PATH, 'r') as f:
        encodings = json.load(f)
    logger.info('Loaded encodings: %d category mappings, %d mean encodings', 
                len(encodings['category_mappings']), 
                len(encodings['mean_encodings']))
    return encodings


def add_time_features(df):
    df['transaction_time'] = pd.to_datetime(df['transaction_time'])
    dt = df['transaction_time'].dt
    df['hour'] = dt.hour
    df['year'] = dt.year
    df['month'] = dt.month
    df['day_of_month'] = dt.day
    df['day_of_week'] = dt.dayofweek
    df.drop(columns='transaction_time', inplace=True)
    return df


def add_distance_features(df):
    df['distance'] = df.apply(
        lambda x: great_circle(
            (x['lat'], x['lon']), 
            (x['merchant_lat'], x['merchant_lon'])
        ).km,
        axis=1
    )
    return df.drop(columns=['lat', 'lon', 'merchant_lat', 'merchant_lon'])


def apply_category_mapping(df, col, mapping):
    new_col = col + '_cat'
    df[new_col] = df[col].apply(
        lambda x: mapping.get('__NAN__' if pd.isna(x) else str(x), 'cat_NAN')
    )
    df.drop(columns=col, inplace=True)
    return df


def apply_mean_encoding(df, col, means):
    mean_col = f'{col}_mean_enc'
    default_mean = np.mean(list(means.values()))
    df[mean_col] = df[col].apply(lambda x: means.get(str(x), default_mean))
    return df


def run_preproc(encodings, input_df):
    input_df = input_df.drop(columns=DROP_COLS)
    
    for col in CATEGORICAL_COLS:
        mapping = encodings['category_mappings'][col]
        input_df = apply_category_mapping(input_df, col, mapping)
    
    logger.info('Category encoding completed. Shape: %s', input_df.shape)
    
    input_df = add_time_features(input_df)
    logger.info('Time features added. Shape: %s', input_df.shape)
    
    cat_cols_encoded = [x + '_cat' for x in CATEGORICAL_COLS]
    time_cols = ['hour', 'year', 'month', 'day_of_month', 'day_of_week']
    all_cat_cols = cat_cols_encoded + time_cols
    
    for col in all_cat_cols:
        input_df[col] = input_df[col].fillna('cat_NAN')
        means = encodings['mean_encodings'].get(col, {})
        input_df = apply_mean_encoding(input_df, col, means)
    
    logger.info('Mean encoding completed. Shape: %s', input_df.shape)
    
    input_df = add_distance_features(input_df)
    
    imputer_means = encodings['imputer_means']
    for col in CONTINUOUS_COLS:
        mean_val = imputer_means.get(col, 0)
        input_df[col] = input_df[col].fillna(mean_val)
    
    for col in CONTINUOUS_COLS:
        input_df[col + '_log'] = np.log(input_df[col] + 1)
        input_df.drop(columns=col, inplace=True)
    
    logger.info('Preprocessing completed. Final shape: %s', input_df.shape)
    
    return input_df
