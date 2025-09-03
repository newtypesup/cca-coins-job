import ccxt
import requests
import pandas as pd
import time
from datetime import datetime, timedelta
import logging
import os
import firebase_admin # type: ignore
from firebase_admin import credentials, firestore # type: ignore
import json

# ----------------- 로깅 설정 -----------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ----------------- Firebase Admin 초기화 -----------------
cred_path = "/secrets/SERVICE_ACCOUNT_KEY"

if not os.path.exists(cred_path):
    cred_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', 'serviceAccountKey.json')
    if not os.path.exists(cred_path):
        service_account_json = os.getenv('FIREBASE_SERVICE_ACCOUNT_JSON')
        if service_account_json:
            cred = credentials.Certificate(json.loads(service_account_json))
        else:
            raise FileNotFoundError(f"Firebase 인증서 파일을 찾을 수 없습니다. 시도한 경로: /secrets/SERVICE_ACCOUNT_KEY, {cred_path}")
    else:
        cred = credentials.Certificate(cred_path)
else:
    cred = credentials.Certificate(cred_path)

firebase_admin.initialize_app(cred)
db = firestore.client()

# ----------------- 제외할 거래소 리스트 -----------------
EXCLUDED_EXCHANGES = [
    'alpaca', 'apex', 'binancecoinm', 'binanceusdm', 'bit2c', 'bitteam', 'blofin',
    'coinbaseinternational', 'coincheck', 'coinmetro', 'defx', 'deribit', 'derive',
    'hibachi', 'huobi', 'hyperliquid', 'krakenfutures', 'kucoinfutures', 'modetrade',
    'oxfun', 'paradex', 'paymium', 'tokocrypto', 'tradeogre', 'wavesexchange',
    'woo', 'woofipro', 'yobit', 'zonda',
]

# ----------------- 컬렉션 이름과 날짜 -----------------
today_str = datetime.utcnow().strftime("%Y%m%d")
tickers_collection = f"tickers_{today_str}"
logos_collection = f"logos_{today_str}"
failed_collection = f"failed_exchanges_{today_str}"

# ----------------- 이전 컬렉션 삭제 -----------------
def delete_old_collections(prefix):
    cutoff_date = datetime.utcnow() - timedelta(days=7)
    cutoff_str = cutoff_date.strftime("%Y%m%d")
    collections = db.collections()
    for col in collections:
        col_id = col.id
        if col_id.startswith(prefix):
            date_part = col_id.split("_")[-1]
            if date_part < cutoff_str:
                # 문서 단위 삭제
                for doc in col.stream():
                    doc.reference.delete()
                logger.info(f"🗑️ 오래된 컬렉션 삭제: {col_id}")

# ----------------- HTX 공용 API 함수 -----------------
def fetch_htx_markets(coin_map, collection_name):
    try:
        url = "https://api.htx.com/v1/common/symbols"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        if not response.text.strip():
            raise ValueError("HTX API 응답이 비어있음")
        res = response.json()
        if res.get("status") != "ok":
            raise ValueError(f"HTX API 상태 오류: {res.get('status')}")
        result = []
        for t in res['data']:
            base = t['base-currency'].upper()
            target = t['quote-currency'].upper()
            pair = f"{base}/{target}"
            full_name = coin_map.get(base, base)
            doc_id = f"{base}_{target}"
            db.collection(collection_name).document(doc_id).set({
                "ticker": base,
                "full_name": full_name,
                "exchange": "htx",
                "pair": pair,
                "vs_currency": target,
                "timestamp": datetime.utcnow()
            })
            result.append({
                "ticker": base,
                "full_name": full_name,
                "exchange": "htx",
                "pair": pair,
                "vs_currency": target
            })
        return result
    except Exception as e:
        logger.error(f"💥 HTX 예상치 못한 오류: {e}")
        raise

# ----------------- 거래소 티커/페어 수집 -----------------
def collect_exchange_tickers():
    delete_old_collections("tickers_")
    delete_old_collections("failed_exchanges_")
    
    cg_coins = requests.get("https://api.coingecko.com/api/v3/coins/list").json()
    coin_map = {c['symbol'].upper(): c['name'] for c in cg_coins}
    
    exchange_ids = [ex for ex in ccxt.exchanges if ex not in EXCLUDED_EXCHANGES]
    
    all_exchange_data = []
    completed_exchanges = []
    failed_exchanges = []

    for ex_id in exchange_ids:
        try:
            if ex_id == "htx":
                data = fetch_htx_markets(coin_map, tickers_collection)
                all_exchange_data.extend(data)
                completed_exchanges.append(ex_id)
                logger.info(f"✅ {ex_id} 처리 완료 (공용 API)")
                continue

            exchange_class = getattr(ccxt, ex_id)
            exchange = exchange_class()
            markets = exchange.load_markets()
            
            for pair, info in markets.items():
                if ":" in pair:
                    pair = pair.split(":")[0]
                ticker = pair.split("/")[0].upper()
                vs_currency = pair.split("/")[1].upper()
                full_name = coin_map.get(ticker, ticker)
                doc_id = f"{ticker}_{vs_currency}"
                db.collection(tickers_collection).document(doc_id).set({
                    "ticker": ticker,
                    "full_name": full_name,
                    "exchange": ex_id,
                    "pair": pair,
                    "vs_currency": vs_currency,
                    "timestamp": datetime.utcnow()
                })
                all_exchange_data.append({
                    "ticker": ticker,
                    "full_name": full_name,
                    "exchange": ex_id,
                    "pair": pair,
                    "vs_currency": vs_currency
                })
            
            completed_exchanges.append(ex_id)
            logger.info(f"✅ {ex_id} 처리 완료 (CCXT)")
            time.sleep(5)
            
        except Exception as e:
            failed_exchanges.append({
                'exchange': ex_id,
                'error': str(e),
                'timestamp': datetime.utcnow()
            })
            db.collection(failed_collection).document(ex_id).set(failed_exchanges[-1])
            logger.warning(f"⚠️ {ex_id} 실패: {e}")
            time.sleep(5)
    
    return all_exchange_data, completed_exchanges, failed_exchanges

# ----------------- CoinGecko 데이터 재시도 호출 -----------------
def get_with_retry(url, params, retries=5, backoff_factor=2, initial_delay=1):
    delay = initial_delay
    for attempt in range(retries):
        try:
            response = requests.get(url, params=params, timeout=30)
            if response.status_code == 200:
                return response.json()
            if attempt < retries - 1:
                time.sleep(delay)
                delay *= backoff_factor
        except Exception:
            if attempt < retries - 1:
                time.sleep(delay)
                delay *= backoff_factor
    return None

# ----------------- CoinGecko 상위 2000개 코인 수집 -----------------
def collect_coingecko_top_coins():
    delete_old_collections("logos_")
    url_cg = "https://api.coingecko.com/api/v3/coins/markets"
    params_cg = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 250,
        "page": 1,
        "sparkline": False
    }

    coins_list = []
    for page in range(1, 9):
        params_cg["page"] = page
        data = get_with_retry(url_cg, params_cg)
        if not data:
            break
        for c in data:
            ticker = c.get("symbol", "").upper()
            full_name = c.get("name")
            logo_url = c.get("image")
            market_cap_rank = c.get("market_cap_rank")
            db.collection(logos_collection).document(ticker).set({
                "ticker": ticker,
                "full_name": full_name,
                "logo_url": logo_url,
                "market_cap_rank": market_cap_rank,
                "timestamp": datetime.utcnow()
            })
            coins_list.append({
                "ticker": ticker,
                "full_name": full_name,
                "logo_url": logo_url,
                "market_cap_rank": market_cap_rank
            })
        logger.info(f"✅ Page {page} 처리 완료")
        time.sleep(10)
        
    return pd.DataFrame(coins_list).drop_duplicates(subset=["ticker", "full_name"])

# ----------------- 메인 실행 -----------------
if __name__ == "__main__":
    try:
        start_time = time.perf_counter()
        
        logger.info("   거래소 티커/페어 수집 시작")
        all_data, completed_exchanges, failed_exchanges = collect_exchange_tickers()
        
        logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_data)}개 티커/페어")
        logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
        if failed_exchanges:
            logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")
        
        logger.info("   CoinGecko 상위 2000개 코인 수집 시작")
        df_cg = collect_coingecko_top_coins()
        
        end_time = time.perf_counter()
        logger.info(f"✅ CoinGecko 로고 데이터 수집 완료: {len(df_cg)}개 코인")
        logger.info(f"✅ 전체 데이터 수집 완료")
        logger.info(f"⏱️ 총 소요시간: {end_time - start_time:.2f}초")
        
    except Exception as e:
        logger.error(f"❌ 실행 중 오류 발생: {e}")
        raise

# # 2. 수정된 코드로 Docker 이미지 재빌드
# docker build -t gcr.io/cca-project-470916/coins-job:latest .

# # 3. 새 이미지 푸시
# docker push gcr.io/cca-project-470916/coins-job:latest

# # 4. Job 업데이트
# gcloud run jobs update coins-job \
#   --image gcr.io/cca-project-470916/coins-job:latest \
#   --region=asia-northeast3


# # 1. Job 실행
# gcloud run jobs execute coins-job --region=asia-northeast3

# # 2. 실행 상태 확인
# gcloud run jobs executions list --region=asia-northeast3

# # 3. 실시간 로그 확인
# gcloud alpha run jobs executions logs tail --region=asia-northeast3



# # Cloud Scheduler API 활성화
# gcloud services enable cloudscheduler.googleapis.com



# # 매일 오전 9시 10분 실행 스케줄 생성
# gcloud scheduler jobs create http coins-job-daily \
#   --schedule="10 9 * * *" \
#   --uri="https://asia-northeast3-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/cca-project-470916/jobs/coins-job:run" \
#   --http-method=POST \
#   --headers="Authorization=Bearer $(gcloud auth print-access-token)" \
#   --location=asia-northeast3 \
#   --description="매일 오전 9시 10분 거래소 데이터 수집 Job 실행"



# # 생성된 스케줄 작업 목록 확인
# gcloud scheduler jobs list --location=asia-northeast3

# # 특정 스케줄 작업 상세 정보 확인
# gcloud scheduler jobs describe coins-job-daily --location=asia-northeast3



# # 1. 스케줄 작업 즉시 실행 테스트
# gcloud scheduler jobs run coins-job-daily --location=asia-northeast3

# # 2. 실행 결과 확인
# gcloud run jobs executions list --region=asia-northeast3




# # Job 실패 시 알림을 위한 알림 정책 생성
# gcloud alpha monitoring policies create \
#   --policy-from-file=alert-policy.yaml



# displayName: "Coins Job 실패 알림"
# conditions:
#   - displayName: "Cloud Run Job 실행 실패"
#     conditionThreshold:
#       filter: 'resource.type="cloud_run_job" AND resource.labels.job_name="coins-job"'
#       comparison: COMPARISON_GREATER_THAN
#       thresholdValue: 0
#       duration: 300s
#       trigger:
#         count: 1


# feat: 암호화폐 데이터 수집 시스템 초기 구현