FROM python:3.11-slim

# 기본 패키지 설치
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 의존성 설치
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 앱 소스 복사
COPY main.py .

# Firebase 인증은 환경변수나 Secret을 통해 처리
# JSON 파일은 .dockerignore로 제외하여 보안 강화

# 실행
CMD ["python", "main.py"]