# One image, four components: api | consumer | watcher | executor | migrate   (python -m jobsched <component>)
# All dependencies ship as wheels (confluent-kafka, psycopg-binary), so no compiler is needed.
FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY jobsched ./jobsched
COPY schema ./schema
# Runs as an unprivileged user; the pod securityContext (restricted Pod Security) also forces this.
USER 10001:10001
ENTRYPOINT ["python", "-m", "jobsched"]
CMD ["api"]
