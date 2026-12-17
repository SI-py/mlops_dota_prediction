FROM python:3.12-slim@sha256:b18b261e1b4974b4f321451ad5251ded85abb22c2b8b262da527dda1d031ab30
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app/src
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
RUN groupadd --gid 10001 pulse && useradd --uid 10001 --gid pulse --create-home pulse
COPY src src
COPY artifacts/bootstrap_model.json artifacts/patch_calendar.json artifacts/
COPY artifacts/stage9_state_model.json artifacts/
COPY artifacts/score_v3.json artifacts/score_protocol.json artifacts/score_evaluation.json artifacts/
COPY artifacts/stage14_transfer_model.json artifacts/stage14_transfer_report.json artifacts/
COPY artifacts/stage3_prospective_holdout.json artifacts/
COPY tests tests
COPY pyproject.toml .
USER pulse
CMD ["python", "-m", "dotapulse.worker", "stream"]
