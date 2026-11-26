FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Windows checkouts add CRLF line endings, which break bash scripts
RUN sed -i 's/\r$//' scripts/*.sh && chmod +x scripts/*.sh
EXPOSE 5000
CMD ["bash", "-c", "./scripts/run_local.sh && python3 app/app.py"]