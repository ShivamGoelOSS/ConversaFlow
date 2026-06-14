FROM python:3.11-slim

WORKDIR /app

# ffmpeg required by Whisper for audio decoding
RUN apt-get update && apt-get install -y \
    ffmpeg \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY workers/transcription/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Copy shared library
COPY shared/ /app/shared/

# Copy worker code
COPY workers/transcription/ /app/

CMD ["python", "worker.py"]
