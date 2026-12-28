FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bot.py .

# Keep the Telethon session and bot state on the Compose-mounted volume.
RUN mkdir -p /app/data
ENV SESSION_NAME=/app/data/userbot
ENV STATE_FILE=/app/data/state.json

CMD ["python3", "-u", "bot.py"]
