FROM apache/spark:3.5.1-python3

USER root
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY language_activity_job.py common.py bot_activity_job.py spam_detector_job.py breaking_news_job.py hourly_report_job.py editor_patterns_job.py ./

