FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# eclipse-sumo wheel ships sumo + netconvert (1.29.0); same version as the Windows install.
# The binary is still linked against X11/GL libraries, so they are installed even though no GUI is used.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 libxml2 libatomic1 \
       libx11-6 libxext6 libxrender1 libxft2 libxcursor1 libxfixes3 libxinerama1 libgl1 libglu1-mesa libfontconfig1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bridge.py __init__.py ./

CMD ["python", "bridge.py"]
