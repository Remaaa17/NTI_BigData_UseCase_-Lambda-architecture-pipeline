# Python with the libraries of ml/direction_models.py (processor-only XGBoost, much smaller)
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
# If the library files are saved in wheels/, no internet is needed. If not, pip downloads them.
COPY . /build
RUN LIBS="numpy==2.5.5 pandas==3.1.2 scipy==1.18.1 matplotlib==3.11.2 pillow==13.0.0 plotly==7.2.0 scikit-learn==1.9.1 lightgbm==4.7.0 xgboost-cpu==3.2.0 catboost==1.2.10"; \
    pip install --no-cache-dir --no-index --find-links /build/wheels $LIBS \
    || pip install --no-cache-dir --timeout 120 --retries 10 $LIBS
WORKDIR /work
