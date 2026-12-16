FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir kafka-python==2.2.15
WORKDIR /lab
COPY data/hourly.csv.gz .
COPY load_generator/generator.py .
USER 65532:65532
CMD ["python", "generator.py"]
