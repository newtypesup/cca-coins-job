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

# Secret Manager 전용 초기화 (보안 권장)
service_account_json = os.getenv('FIREBASE_SERVICE_ACCOUNT_JSON')
if service_account_json:
    cred = credentials.Certificate(json.loads(service_account_json))
    firebase_admin.initialize_app(cred)
    db = firestore.client()
else:
    raise ValueError("FIREBASE_SERVICE_ACCOUNT_JSON 환경변수가 설정되지 않았습니다. Secret Manager에서 시크릿을 주입해주세요.")

# ----------------- 제외할 거래소 리스트 -----------------
EXCLUDED_EXCHANGES = [
                    'alpaca', 'ace', 'idex', 'deribit', 'huobi', 'coinmetro', 'ndax', 'tradeogre', 'currencycom', 'kuna', 'lykke'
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
        headers = {
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
            "Accept": "application/json",
            "Connection": "close",
        }
        response = requests.get(url, timeout=30, headers=headers)
        if response.status_code == 403:
            raise ValueError("HTX 403 Forbidden: WAF/접근 제한으로 공용 API 접근이 차단됨")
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
            # Firestore 문서 ID는 특수문자 제한이 있으므로 안전하게 생성 (htx_접두)
            doc_id = f"htx_{base}_{target}".replace("/", "_").replace(".", "_").replace("#", "_").replace("$", "_").replace("[", "_").replace("]", "_")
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

    # ----- 선택적 화이트리스트 적용 -----
    whitelist_raw = os.getenv('EXCHANGE_WHITELIST', '').strip()
    if whitelist_raw:
        whitelist = [x for x in [s.strip() for s in whitelist_raw.split(',')] if x]
        exchange_ids = [ex for ex in exchange_ids if ex in whitelist]

    # ----- 샤딩 적용 (예: SHARD_COUNT=4, SHARD_INDEX=0..3) -----
    exchange_ids = sorted(exchange_ids)
    # Cloud Run Job 멀티태스크 자동 인식 (환경변수 미설정 시 CLOUD_RUN_TASK_* 사용)
    shard_count = int(os.getenv('SHARD_COUNT') or os.getenv('CLOUD_RUN_TASK_COUNT', '1'))
    shard_index = int(os.getenv('SHARD_INDEX') or os.getenv('CLOUD_RUN_TASK_INDEX', '0'))
    if shard_count > 1:
        exchange_ids = [ex for i, ex in enumerate(exchange_ids) if i % shard_count == shard_index]

    # ----- 1회 실행 최대 처리 개수 제한 -----
    max_exchanges = int(os.getenv('MAX_EXCHANGES_PER_RUN', '0'))
    if max_exchanges > 0:
        exchange_ids = exchange_ids[:max_exchanges]

    logger.info(f"🎯 대상 거래소 수: {len(exchange_ids)} (shard {shard_index}/{shard_count})")
    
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
                # 접미 ":QUOTE" 제거 (예: "AVAX/GUSD:GUSD")
                if ":" in pair:
                    pair = pair.split(":")[0]
                # "/" 없는 심볼 보완 시도 (예: 파생상품 심볼)
                if "/" not in pair:
                    base_sym = (info.get('base') or '').upper()
                    quote_sym = (info.get('quote') or '').upper()
                    if base_sym and quote_sym:
                        pair = f"{base_sym}/{quote_sym}"
                    else:
                        # 불완전 심볼은 스킵
                        continue
                ticker = pair.split("/")[0].upper()
                vs_currency = pair.split("/")[1].upper()
                full_name = coin_map.get(ticker, ticker)
                # Firestore 문서 ID는 특수문자 제한이 있으므로 안전하게 생성 (exchange_ticker_vs)
                doc_id = f"{ex_id}_{ticker}_{vs_currency}".replace("/", "_").replace(".", "_").replace("#", "_").replace("$", "_").replace("[", "_").replace("]", "_")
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
        run_mode = os.getenv('RUN_MODE', 'all').strip().lower()

        if run_mode == 'tickers':
            logger.info("   거래소 티커/페어 수집 시작 (RUN_MODE=tickers)")
            all_data, completed_exchanges, failed_exchanges = collect_exchange_tickers()
            logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_data)}개 티커/페어")
            logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
            if failed_exchanges:
                logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")

        elif run_mode == 'coingecko':
            logger.info("   CoinGecko 상위 2000개 코인 수집 시작 (RUN_MODE=coingecko)")
            df_cg = collect_coingecko_top_coins()
            logger.info(f"✅ CoinGecko 로고 데이터 수집 완료: {len(df_cg)}개 코인")

        elif run_mode == 'cleanup':
            logger.info("   오래된 컬렉션 정리 시작 (RUN_MODE=cleanup)")
            delete_old_collections("tickers_")
            delete_old_collections("failed_exchanges_")
            delete_old_collections("logos_")
            logger.info("✅ 오래된 컬렉션 정리 완료")

        else:
            logger.info("   거래소 티커/페어 수집 시작 (RUN_MODE=all)")
            all_data, completed_exchanges, failed_exchanges = collect_exchange_tickers()
            logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_data)}개 티커/페어")
            logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
            if failed_exchanges:
                logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")

            logger.info("   CoinGecko 상위 2000개 코인 수집 시작")
            df_cg = collect_coingecko_top_coins()
            logger.info(f"✅ CoinGecko 로고 데이터 수집 완료: {len(df_cg)}개 코인")

        end_time = time.perf_counter()
        logger.info(f"✅ 실행 완료 (mode={run_mode})")
        logger.info(f"⏱️ 총 소요시간: {end_time - start_time:.2f}초")
        
    except Exception as e:
        logger.error(f"❌ 실행 중 오류 발생: {e}")
        raise