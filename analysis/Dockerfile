FROM python:3.12-slim
RUN pip install --no-cache-dir matplotlib==3.*
WORKDIR /work
ENTRYPOINT ["python", "/work/analysis/analyze.py"]
