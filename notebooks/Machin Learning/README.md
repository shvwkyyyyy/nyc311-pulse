# NYC 311 Service Requests (2025): Predicting Complaint Resolution Speed

**Big Data Analytics – Phase 4: Machine Learning with PySpark MLlib**

This project uses NYC 311 service-request data to predict whether a complaint will be resolved **fast (within 6 hours)** or **slow (more than 6 hours)**. It also explores whether the actual resolution time can be estimated with a regression model.

## Table of Contents

1. [Problem Definition](#1-problem-definition)
2. [Dataset](#2-dataset)
3. [Machine Learning Workflow](#3-machine-learning-workflow)
4. [Target Definition and Data Split](#4-target-definition-and-data-split)
5. [Feature Engineering and Preprocessing](#5-feature-engineering-and-preprocessing)
6. [Classification Models and Results](#6-classification-models-and-results)
7. [Random Forest Feature Importance](#7-random-forest-feature-importance)
8. [Regression: Predicting Resolution Time](#8-regression-predicting-resolution-time)
9. [Insights and Recommendations](#9-insights-and-recommendations)
10. [Limitations](#10-limitations)
11. [Setup and Reproduction](#11-setup-and-reproduction)

---

## 1. Problem Definition

NYC 311 receives millions of non-emergency complaints. Some are resolved within hours, while others take days or weeks. Predicting which complaints are likely to take longer can help agencies prioritise follow-up, allocate resources and set more realistic expectations.

**Classification task**
- **Input:** information available when a complaint is submitted, such as agency, complaint type, descriptor, location type, borough, community board, submission channel, coordinates and time-related features.
- **Output:** `0` = fast (6 hours or less), `1` = slow (more than 6 hours).

A second task uses regression to estimate the complaint's actual resolution time.

## 2. Dataset

- **Dataset:** NYC 311 Service Requests, 2025 (cleaned dataset prepared by the team).
- **Original source:** [NYC Open Data – 311 Service Requests from 2010 to Present](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9).
- **Size:** 3,655,759 records and 24 columns in the cleaned main dataset, stored as Parquet and partitioned by year/month.
- **Additional files:** six topic-specific subsets (vehicle, taxi, bridge/highway, parks, graffiti and derelict vehicles). Their `unique_key` values are already present in the main dataset, so they are subsets rather than additional records. The ML workflow uses the main dataset.

The data files are not included in this repository because of their size.

## 3. Machine Learning Workflow

```text
Cleaned NYC 311 Parquet data
        |
        v
Calculate resolution time
        |
        v
Remove records without a closing date
        |
        v
Time-based train/test split (months 1–10 / months 11–12)
        |
        v
Create fast/slow target using a 6-hour threshold
        |
        v
Feature engineering and preprocessing
        |
        v
Classification:
Logistic Regression | Random Forest | GBT
        |
        v
Compare classification results
        |
        v
Regression:
Linear Regression vs. constant-median baseline
        |
        v
Insights, recommendations and limitations
```

## 4. Target Definition and Data Split

The resolution time is calculated as:

```text
resolution_hours = (closed_date - created_date) / 3600
```

Records without `closed_date` cannot be assigned a resolution-time target, so 55,148 records (about 1.5%) were removed. This leaves **3,600,611 labelled records**.

### Time-based split

The data is split before selecting the classification threshold, to avoid using information from the test period to define the target:

| Set | Months | Rows | Fast (0) | Slow (1) | Slow share |
|---|---:|---:|---:|---:|---:|
| Train | January–October | 2,972,124 | 1,481,430 | 1,490,694 | 50.2% |
| Test | November–December | 628,487 | 285,422 | 343,065 | 54.6% |

### Selecting the threshold

The threshold was selected using the training set only:

| Candidate threshold | Slow complaints in training set |
|---:|---:|
| 2 hours | 63.9% |
| 4 hours | 54.5% |
| **6 hours** | **50.2%** |
| 12 hours | 44.2% |
| 24 hours | 36.9% |
| 48 hours | 29.1% |

The project uses **6 hours** because it produces nearly balanced classes and has a clear practical interpretation. The majority-class baseline accuracy on the test set is approximately **54.6%**.

## 5. Feature Engineering and Preprocessing

The aim of preprocessing is to convert the original columns into a numeric `features` vector that Spark MLlib models can use.

### Time features

The following features are created from `created_date`:

- `created_hour`: hour of the day (0–23).
- `created_dayofweek`: day of the week (1 = Sunday, 7 = Saturday).
- `is_weekend`: 1 for Saturday or Sunday, otherwise 0.

### Missing values and categorical reduction

- Missing categorical values are replaced with `"Unknown"`.
- Missing latitude and longitude values are imputed using the median learned from the training set.
- For `complaint_type`, `descriptor` and `location_type`, only the 30 most frequent training-set categories are retained. Other categories are grouped as `"Other"`.
- The top-30 categories cover 80.9% of training rows for `complaint_type`, 61.3% for `descriptor` and 87.2% for `location_type`.
- `incident_zip` is excluded because community board and coordinate features already provide location information.

### Final feature set

- **Categorical features (7):** `agency`, `complaint_type`, `descriptor`, `borough`, `open_data_channel_type`, `location_type`, `community_board`.
- **Numeric features (5):** `latitude`, `longitude`, `created_hour`, `created_dayofweek`, `is_weekend`.

### Spark ML preprocessing pipeline

The pipeline contains:

1. `StringIndexer` – converts categorical values into numeric indices.
2. `OneHotEncoder` – converts category indices into binary feature vectors.
3. `Imputer` – fills missing latitude and longitude values using training-set medians.
4. `VectorAssembler` – combines all processed columns into one `features` vector.

The preprocessing pipeline and category lists are fitted on the training set only, then applied to both datasets. `handleInvalid="keep"` allows the pipeline to handle categories that appear only in the test set.

The final feature vector has **207 dimensions**. The prepared datasets contain 2,972,124 training rows and 628,487 test rows.

### Leakage prevention

The following columns are excluded because they are only known after a complaint is resolved: `closed_date`, `status`, `resolution_description`, `resolution_action_updated_date` and `resolution_hours`. The `month` column is also excluded because the train and test periods contain different months. The threshold, category lists, indexers and imputation values are learned from the training data only.

## 6. Classification Models and Results

Three classifiers are trained using the same training/test split and preprocessed features:

- **Logistic Regression:** a fast linear baseline classifier.
- **Random Forest:** combines multiple decision trees trained on sampled data.
- **Gradient-Boosted Trees (GBT):** builds trees sequentially, with each tree attempting to correct errors made by the current ensemble.

The positive class is **slow (1)**. All test metrics below are calculated on November–December 2025.

### Model settings

| Model | Main settings |
|---|---|
| Logistic Regression | `maxIter=20` |
| Random Forest | `numTrees=30`, `maxDepth=10`, `seed=42` |
| GBT | `maxIter=20`, `maxDepth=5`, `stepSize=0.1`, `seed=42` |

### Test-set comparison

| Model | Accuracy | Precision | Recall | F1-score | AUC | Training time |
|---|---:|---:|---:|---:|---:|---:|
| Logistic Regression | 0.9068 | **0.9340** | 0.8923 | 0.9127 | 0.9489 | **29.7 s** |
| Random Forest | 0.9064 | 0.9199 | **0.9076** | 0.9137 | 0.9370 | 332.2 s |
| GBT | **0.9084** | 0.9323 | 0.8973 | **0.9145** | **0.9491** | 442.8 s |

### Train-set metrics

These results help check whether the models behave very differently on the training and test data.

| Model | Accuracy | Precision | Recall | F1-score | AUC |
|---|---:|---:|---:|---:|---:|
| Logistic Regression | 0.8899 | 0.9187 | 0.8562 | 0.8864 | 0.9508 |
| Random Forest | 0.8840 | 0.8881 | 0.8796 | 0.8838 | 0.9343 |
| GBT | 0.8932 | 0.9203 | 0.8617 | 0.8901 | 0.9514 |

### Main observations

- All three classifiers achieve test accuracy above 90%, substantially higher than the 54.6% majority-class baseline.
- GBT has the highest Accuracy (0.9084), F1-score (0.9145) and AUC (0.9491), but its advantage over Logistic Regression is very small.
- Random Forest has the highest Recall (0.9076), meaning it identifies the largest share of actual slow complaints.
- Logistic Regression gives very similar predictive performance while training much faster: about 29.7 seconds, compared with 332.2 seconds for Random Forest and 442.8 seconds for GBT.
- Therefore, GBT is marginally strongest on the overall test metrics, while Logistic Regression is the more computationally efficient choice. The best choice depends on whether a small metric improvement or lower training cost is more important.

### Confusion matrices

Rows represent actual classes and columns represent predicted classes.

**Logistic Regression**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 263,800 | 21,622 |
| Actual slow | 36,940 | 306,125 |

**Random Forest**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 258,302 | 27,120 |
| Actual slow | 31,714 | 311,351 |

**GBT**

| | Predicted fast | Predicted slow |
|---|---:|---:|
| Actual fast | 263,075 | 22,347 |
| Actual slow | 35,244 | 307,821 |

## 7. Random Forest Feature Importance

Random Forest feature importance shows how much each feature contributes to reducing impurity across the model's trees. The one-hot encoded features are grouped back into their original columns.

| Original column | Importance |
|---|---:|
| `agency` | 0.3867 |
| `location_type` | 0.2828 |
| `complaint_type` | 0.1659 |
| `descriptor` | 0.1235 |
| `open_data_channel_type` | 0.0250 |
| `community_board` | 0.0076 |
| `borough` | 0.0023 |
| `latitude` | 0.0020 |
| `is_weekend` | 0.0016 |
| `longitude` | 0.0012 |
| `created_hour` | 0.0012 |
| `created_dayofweek` | 0.0000 |

The four leading columns (`agency`, `location_type`, `complaint_type` and `descriptor`) account for about **96%** of the total importance.

The most important individual features are:

- `agency = NYPD`: approximately 26.1%.
- `location_type = Street/Sidewalk`: approximately 14.3%.
- `agency = HPD`: approximately 9.8%.

Time-related and geographic features contribute relatively little in this model. Feature importance describes the model's learned associations; it does not show that a feature causes a complaint to be resolved faster or slower.

## 8. Regression: Predicting Resolution Time

In addition to classifying complaints as fast or slow, the notebook tests whether the actual resolution time can be predicted.

### Target and preparation

The regression target is `resolution_hours`, transformed using:

```python
log1p(resolution_hours)
```

The transformation is used because resolution time is highly right-skewed. The 99th percentile in the training data is approximately **5,394.28 hours**. Training target values are capped at this training-set percentile, while test resolution times are not clipped.

The same feature set, training period and test period used in classification are reused for regression.

### Model and baseline

- **Linear Regression:** predicts the log-transformed resolution time.
- **Baseline:** predicts the same constant value (the training-set median log resolution time) for every test complaint.

### Regression results

| Model | RMSE (log) | MAE (log) | R² | MAE (hours) | Median error (hours) |
|---|---:|---:|---:|---:|---:|
| Baseline (constant median) | 2.3341 | 1.8582 | -0.1446 | 214.28 | 6.04 |
| Linear Regression | **1.1169** | **0.8050** | **0.7379** | **175.74** | 6.21 |

Linear Regression training time: **9.3 seconds**.

### Interpretation

- On the log scale, Linear Regression performs much better than the baseline: RMSE decreases from 2.3341 to 1.1169, and MAE decreases from 1.8582 to 0.8050.
- A log-scale MAE of 0.805 corresponds to a typical multiplicative difference of roughly 2.2 between the predicted and actual time, compared with roughly 6.4 for the baseline.
- R² = 0.7379 indicates that the model explains about 74% of the variation in log resolution time.
- In hours, the mean absolute error improves from 214.28 to 175.74 hours. However, the median error is 6.21 hours for Linear Regression, slightly worse than the baseline's 6.04 hours.
- The regression model captures the broad scale of resolution time better than the baseline, but it does not reliably estimate the exact number of hours. The fast/slow classification is therefore the more dependable formulation for this project.

## 9. Insights and Recommendations

### Key insights

1. **Agency is the strongest predictor.** It contributes about 38.7% of Random Forest feature importance. In the training data, approximately 11.9% of NYPD complaints are slow, compared with 97.9% of HPD complaints.
2. **Four columns contain most of the predictive signal.** Agency, location type, complaint type and descriptor account for about 96% of Random Forest importance.
3. **A simpler classifier is competitive.** Logistic Regression achieves an F1-score of 0.9127, close to Random Forest (0.9137) and GBT (0.9145), while requiring much less training time.
4. **The slow-complaint rate changes during the year.** It is about 61.1% in January, falls to around 44.8%–47.5% during June–September, and rises to 56.8% in December. The test period has a higher slow-complaint share (54.6%) than the training period (50.2%).
5. **Exact resolution time is harder to predict than the fast/slow category.** Regression improves the mean error, but its median error in hours is not better than the constant-median baseline.

### Recommendations

1. Use the classification model when a complaint is submitted to flag cases that may take more than six hours.
2. Review agencies and complaint types with high slow-resolution rates. For example, the training-set slow rates include HPD (97.9%), DSNY (85.6%) and DOB (85.0%). These rates should be interpreted in the context of the types of complaints handled by each agency.
3. Retrain and monitor the model periodically, preferably using multiple years of data, to account for seasonal patterns and changes in agency operations.

These findings are associations in the dataset, not proof of cause and effect.

## 10. Limitations

- Complaints without a `closed_date` (about 1.5%) were removed because their resolution time is unknown. These cases may be slower than average, which can bias the labelled dataset toward faster resolutions.
- The dataset covers one year only. The model is trained on January–October and tested on November–December, so it cannot learn the full seasonal pattern of the test months from earlier years.
- The share of slow complaints differs between training (50.2%) and testing (54.6%), indicating some change in the target distribution over time.
- The top-30 reduction groups less frequent categories into `"Other"`, which removes detail from the original category values.
- The six-hour threshold is a modelling choice. Different thresholds would produce different class balances and potentially different model performance.
- No hyperparameter tuning was performed; the focus was on building a scalable end-to-end MLlib workflow.
- The ML phase ran in Google Colab on a local copy of data exported from HDFS. The scalability test used a single machine.
- Regression estimates the general scale of resolution time but is not sufficiently accurate for precise hour-level predictions.

## 11. Setup and Reproduction

**Environment:** Google Colab with Python 3 and Java available, or another environment with a compatible Java installation and PySpark.

### Steps

1. Upload the cleaned dataset archive (`nyc311_2025_cleaned-*.zip`) to the Colab session, or place the extracted `nyc311_2025_cleaned/` folder beside the notebook.
2. Open `NYC_ML.ipynb`.
3. Run the notebook cells in order. The notebook installs/sets up PySpark, extracts and loads the data, starts the Spark session, prepares the classification and regression datasets, trains the models and evaluates their results.
4. The final cell calls `spark.stop()` to release Spark resources.

**Notes**
- Run cells in order because later steps depend on objects created earlier, including `train_prepared` and `test_prepared`.
- In the recorded run, Logistic Regression took about 30 seconds, Random Forest about 332 seconds, GBT about 443 seconds, and Linear Regression about 9 seconds. Actual times depend on the machine and available resources.
- The classification models use `seed=42` where applicable.
