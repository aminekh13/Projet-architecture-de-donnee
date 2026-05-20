FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
      curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Mode par défaut : streaming. Pour batch, override avec : docker run ... MODE=batch
ENV MODE=streaming

CMD ["python", "-u", "main.py"]
