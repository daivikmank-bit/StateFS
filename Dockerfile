# Coordinator, nodes and the scripted workloads. The KV and benchmark code needs requirements.txt instead.
FROM python:3.14-slim
WORKDIR /app
RUN pip install --no-cache-dir msgpack==1.2.4
COPY statefs statefs
COPY apps apps
CMD ["python", "-m", "statefs.coordinator", "--help"]
