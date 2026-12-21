FROM python:3.12-slim
WORKDIR /app
COPY order_platform ./order_platform
COPY demo.py ./
COPY tests ./tests
ENV PYTHONUNBUFFERED=1
RUN python3 -m unittest discover -s tests
CMD ["python3", "demo.py"]
