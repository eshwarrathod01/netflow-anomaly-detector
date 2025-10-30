# Anomaly Detection Models

This directory contains statistical models and ML artifacts for anomaly detection.

## Current Approach

**Threshold-based Detection** (v1.0)
- Method: Fixed threshold on total bytes per destination per 1-minute window
- Threshold: 100,000 bytes
- Pros: Simple, fast, no training required
- Cons: Not adaptive to traffic patterns, high false positive rate

## Future Models

### Statistical Models

**Z-Score Detection** (planned v1.1)
- Calculate moving average and standard deviation per destination over 1-hour window
- Flag anomalies when: `current_value > mean + (3 * stddev)`
- Implementation: PySpark stateful aggregation

**Exponential Smoothing** (planned v1.2)
- Use Holt-Winters exponential smoothing for time-series forecasting
- Detect anomalies when actual traffic deviates from forecast
- Better for seasonal patterns

### Machine Learning Models

**Isolation Forest** (planned v2.0)
- Unsupervised learning for outlier detection
- Train on historical NetFlow data features: bytes, packet count, duration, src/dst entropy
- Scikit-learn implementation, deployed via PySpark pandas_udf

**LSTM Autoencoder** (planned v2.1)
- Deep learning approach for time-series anomaly detection
- Reconstruct normal traffic patterns, flag high reconstruction error
- TensorFlow/PyTorch implementation

**Graph Neural Network** (planned v3.0)
- Model network topology as a graph
- Detect anomalous communication patterns and lateral movement
- DGL or PyTorch Geometric implementation

## Model Artifacts

Place trained models in this directory:
- `anomaly_model.pkl` - Scikit-learn models (Isolation Forest, etc.)
- `lstm_model.h5` - Keras/TensorFlow models
- `model_metadata.json` - Training parameters, accuracy metrics, feature importance

## Training Pipeline

Future enhancement: Add notebooks in `/notebooks` for:
1. Data exploration and feature engineering
2. Model training and hyperparameter tuning
3. Model evaluation and comparison
4. Model deployment and A/B testing
