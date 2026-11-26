FROM python:3.13-slim
RUN pip install --no-cache-dir httpx==0.28.1 uvloop==0.21.0
COPY loadgen.py /loadgen.py
ENTRYPOINT ["python", "-u", "/loadgen.py"]
