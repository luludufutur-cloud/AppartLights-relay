FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV PYTHONUNBUFFERED=1
# L'hebergeur (Render) fournit $PORT ; server.py l'ecoute sur 0.0.0.0:$PORT.
CMD ["python", "server.py"]
