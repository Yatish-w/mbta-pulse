FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pulse ./pulse
ENV PYTHONUNBUFFERED=1
# command is set per service in docker-compose.yml
