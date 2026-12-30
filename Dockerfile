FROM python:3.12-slim
WORKDIR /app
COPY app/ /app/
ENV BEACON_DATA=/data BEACON_PORT=3031
VOLUME ["/data"]
EXPOSE 3031
CMD ["python3", "/app/beacon.py"]
