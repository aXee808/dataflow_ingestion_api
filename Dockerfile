FROM python:3.11-slim

WORKDIR /app

# Dépendances système
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Installation des dépendances Python
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Le code sera monté depuis la machine hôte
CMD ["tail", "-f", "/dev/null"]