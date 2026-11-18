FROM apache/spark:4.1.4-python3
USER root
# pandas + pyarrow: required by applyInPandasWithState (alerts)
RUN pip install --no-cache-dir pandas pyarrow \
 && mkdir -p /home/spark/.ivy2.5.2 && chown -R spark /home/spark
USER spark
