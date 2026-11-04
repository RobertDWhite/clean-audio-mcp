FROM python:3.13-slim-trixie

# ffmpeg 7.1 (asendcmd, -/filter_complex, eac3) and mkvmerge for MKV remuxing.
RUN apt-get update \
 && apt-get upgrade -y \
 && apt-get install -y --no-install-recommends ffmpeg mkvtoolnix \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r requirements.txt "certifi>=2026.10.18"

COPY server.py pipeline.py words.py ./

ENV PORT=8080 PYTHONUNBUFFERED=1
EXPOSE 8080

USER 1000:1000

CMD ["python", "server.py"]
