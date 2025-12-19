import pandas as pd
import logging
from catboost import CatBoostClassifier

logger = logging.getLogger(__name__)

model = CatBoostClassifier()
model.load_model('./models/my_catboost.cbm')
logger.info('Model loaded successfully')

MODEL_THRESHOLD = 0.98
CATEGORICAL_COLS = [
    'hour', 'year', 'month', 'day_of_month', 'day_of_week',
    'gender_cat', 'merch_cat', 'cat_id_cat', 
    'one_city_cat', 'us_state_cat', 'jobs_cat'
]


def make_pred(dt, source_info="kafka"):
    for col in CATEGORICAL_COLS:
        if col in dt.columns:
            dt[col] = dt[col].astype(str)

    proba = model.predict_proba(dt)[:, 1]
    
    submission = pd.DataFrame({
        'score': proba,
        'fraud_flag': (proba > MODEL_THRESHOLD).astype(int)
    })
    
    logger.info(f'Prediction complete for {source_info}')
    return submission
