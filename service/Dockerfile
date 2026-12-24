FROM python:3.12-alpine
RUN apk add --no-cache ffmpeg && pip install --no-cache-dir --root-user-action=ignore anthropic
ENV PYTHONUNBUFFERED=1
COPY rattrap.py /opt/rattrap/rattrap.py
# /app holds cams.json (your cameras + secrets) and the service's state files
VOLUME /app
CMD ["python", "/opt/rattrap/rattrap.py"]
