from datetime import timedelta
from pathlib import Path
from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float64
patient = Entity(name='patient', join_keys=['patient_id'])
source = FileSource(path=str(Path(__file__).parent / 'data/features.parquet'), timestamp_field='event_timestamp')
view = FeatureView(name='patient_features', entities=[patient], ttl=timedelta(days=3650), schema=[Field(name=c, dtype=Float64) for c in ['age', 'cholesterol', 'bmi', 'medication_count', 'length_of_stay', 'systolic', 'diastolic', 'gender_Male', 'gender_Female', 'gender_Other', 'diabetes_Yes', 'diabetes_No', 'hypertension_Yes', 'hypertension_No', 'discharge_destination_Home', 'discharge_destination_Rehab', 'discharge_destination_Nursing_Facility']], source=source, online=True)
