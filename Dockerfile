FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt bot.py ./

RUN pip install --no-cache-dir -r requirements.txt

# ENV прямо здесь — отдельный .env не нужен
ENV PYTHONUNBUFFERED=1
ENV PORT=8080
ENV DB_PATH=/app/data/offers.db
ENV BOT_TOKEN=8719217668:AAETa0nl1SMeXvv1b-7CdkeoHvcBfjiX8Lw

EXPOSE 8080

VOLUME ["/app/data"]

CMD ["python", "-u", "bot.py"] 
