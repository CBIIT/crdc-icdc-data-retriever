FROM python:3.13-slim

WORKDIR /usr/src/app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py config_loader.py ./
COPY core/ core/
COPY utils/ utils/
COPY config/ config/

RUN useradd --no-create-home --uid 10001 appuser \
    && mkdir logs && chown appuser logs

USER appuser

ENV CONFIG_FILE=config/icdc.yaml
ENV PYTHONUNBUFFERED=1

CMD ["sh", "-c", "python main.py --config \"$CONFIG_FILE\""]
