FROM python:3.12-slim

RUN pip install --no-cache-dir \
    streamlit==1.41.1 \
    pymongo==4.10.1 \
    plotly==5.24.1 \
    numpy==2.2.1 \
    pandas==2.2.3 \
    requests==2.32.3 \
    streamlit-autorefresh==1.0.1

WORKDIR /app
COPY dashboard/app.py /app/app.py

EXPOSE 8501
CMD ["streamlit", "run", "/app/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
