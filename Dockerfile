FROM python:3.12-slim

WORKDIR /repro

COPY reproduce_deadlock.py reproduce_no_deadlock_subprocess.py ./
COPY entrypoint.sh ./
RUN chmod +x entrypoint.sh

ENTRYPOINT ["./entrypoint.sh"]
