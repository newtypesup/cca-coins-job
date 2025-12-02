import requests
import time
from datetime import datetime, timedelta, timezone
import logging
import os
import firebase_admin # type: ignore
from firebase_admin import credentials, firestore # type: ignore
import json
from typing import Dict, Optional, Tuple
from exchange_urls import get_exchange_api_url

kst = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=9)))
# ----------------- 로깅 설정 -----------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ----------------- Firebase Admin 초기화 -----------------
# Secret Manager 전용 초기화 (보안 권장)
service_account_json = os.getenv('FIREBASE_SERVICE_ACCOUNT_JSON')
if not service_account_json:
    # Cloud Run Jobs에서 시크릿 파일 경로로 시도
    secret_file = '/secrets/SERVICE_ACCOUNT_KEY'
    if os.path.exists(secret_file):
        try:
            with open(secret_file, 'r', encoding='utf-8') as f:
                service_account_json = f.read()
            logger.info("✅ Secret Manager에서 서비스 계정 키 로드 성공")
        except Exception as e:
            logger.error(f"❌ Secret Manager 파일 읽기 실패: {e}")
            raise ValueError(f"Secret Manager 파일 읽기 실패: {e}")
    else:
        logger.warning(f"⚠️ Secret Manager 파일이 존재하지 않음: {secret_file}")
    
if service_account_json:
    try:
        cred = credentials.Certificate(json.loads(service_account_json))
        firebase_admin.initialize_app(cred)
        db = firestore.client()
        logger.info("✅ Firebase Admin 초기화 성공")
    except json.JSONDecodeError as e:
        logger.error(f"❌ 서비스 계정 JSON 파싱 실패: {e}")
        raise ValueError(f"서비스 계정 JSON 파싱 실패: {e}")
    except Exception as e:
        logger.error(f"❌ Firebase Admin 초기화 실패: {e}")
        raise ValueError(f"Firebase Admin 초기화 실패: {e}")
else:
    error_msg = "Firebase 서비스 계정 키를 찾을 수 없습니다. FIREBASE_SERVICE_ACCOUNT_JSON 환경변수 또는 /secrets/SERVICE_ACCOUNT_KEY 파일을 확인해주세요."
    logger.error(f"❌ {error_msg}")
    raise ValueError(error_msg)

# ----------------- CoinGecko API 설정 -----------------
# CoinGecko API를 사용하여 상위 20개 거래소 처리   
# ----------------- 컬렉션 이름과 날짜 -----------------
today_str = kst.strftime("%Y%m%d")
tickers_collection = "tickers"  # 날짜 제거, 단일 컬렉션 사용
coins_collection = "coins"      # 날짜 제거, 단일 컬렉션 사용
failed_collection = f"failed_exchanges_{today_str}"
completed_collection = f"completed_exchanges_{today_str}"
failed_pings_collection = f"failed_pings_{today_str}"

# ----------------- 상수 정의 (반복 사용 값 통일) -----------------
# 선별된 19개 거래소 목록 (순서 중요, huobi 제외, bitfinex 제외)
SELECTED_EXCHANGE_IDS = [
    'upbit', 'bithumb', 'binance', 'bybit_spot', 'okex',
    'kucoin', 'gate', 'bitget', 'mxc',
    'kraken', 'crypto_com', 'gdax', 'bingx', 'bitstamp',
    'gemini', 'bitmart', 'digifinex', 'poloniex', 'lbank'
]

# Firestore 배치 처리 상수
MAX_BATCH_SIZE = 250  # Firestore 배치 제한 (안정성과 속도 균형)
MAX_BATCH_SIZE_LARGE = 500  # 대량 삭제용 배치 크기

# API 호출 상수
API_TIMEOUT = 10  # API 호출 타임아웃 (초)
PING_DELAY = 0.5  # API 상태 확인 간 대기 시간 (초)

# CoinGecko API 상수
COINGECKO_MAX_PAGES = 2  # CoinGecko 거래소 리스트 최대 페이지 수
COINGECKO_PER_PAGE = 200  # 페이지당 거래소 수
COINGECKO_TICKER_MAX_PAGES = 50  # 거래소별 티커 최대 페이지 수
COINGECKO_TICKER_PER_PAGE = 100  # 페이지당 티커 수
COINGECKO_COIN_PER_PAGE = 250  # 코인 수집 페이지당 코인 수

# 대기 시간 상수 (초)
UPBIT_PAGE_DELAY = 16  # Upbit 첫 페이지 대기 시간
UPBIT_PAGE_INTERVAL = 31  # Upbit 페이지 간 대기 시간
UPBIT_PAGE_EXTRA_DELAY = 70  # Upbit 4페이지마다 추가 대기
UPBIT_EXCHANGE_DELAY = 30  # Upbit 거래소 간 대기 시간
OTHER_EXCHANGE_PAGE_DELAY = 16  # 다른 거래소 페이지 간 대기 시간
OTHER_EXCHANGE_PAGE_EXTRA_DELAY = 70  # 다른 거래소 5페이지마다 추가 대기
OTHER_EXCHANGE_DELAY = 15  # 다른 거래소 간 대기 시간
COINGECKO_PAGE_DELAY = 2  # CoinGecko 페이지 간 대기 시간
COINGECKO_COIN_PAGE_DELAY = 15  # CoinGecko 코인 페이지 간 대기 시간
QUERY_DELAY = 1  # 쿼리 지연 대응을 위한 대기 시간 (초)

# 재시도 및 타임아웃 상수
MAX_RETRIES = 3  # 페이지 수집 최대 재시도 횟수
COINGECKO_RETRY_TIMEOUT = 30  # CoinGecko 재시도 함수 타임아웃 (초)
COINGECKO_RETRIES = 5  # CoinGecko 재시도 횟수
COINGECKO_BACKOFF_FACTOR = 2  # CoinGecko 재시도 백오프 배수
COINGECKO_INITIAL_DELAY = 1  # CoinGecko 재시도 초기 지연 (초)

# 데이터 보관 기간 상수 (일)
COMPLETED_EXCHANGES_RETENTION_DAYS = 3  # completed_exchanges 보관 기간
FAILED_EXCHANGES_RETENTION_DAYS = 7  # failed_exchanges 보관 기간
TICKERS_RETENTION_DAYS = 100  # tickers 보관 기간
COINS_RETENTION_DAYS = 14  # coins 보관 기간
EXCHANGES_RETENTION_DAYS = 2  # exchanges 보관 기간 (버전 기준)

# 코인 수집 상수
COINGECKO_COIN_MAX_PAGES = 8  # 코인 수집 최대 페이지 수 (8페이지 × 250개 = 2000개)

# Firestore 문서 크기 제한 상수
MAX_TICKERS_PER_DOC = 800  # exchanges 문서당 최대 티커 수 (기본값)
MAX_DOC_SIZE_BYTES = 900000  # Firestore 문서 최대 크기 (900KB, 여유있게)
MIN_TICKERS_PER_DOC = 100  # exchanges 문서당 최소 티커 수

# 폴백 처리 상수
FALLBACK_LIMIT = 100  # 폴백 시 문서 제한 개수

# ----------------- 이전 컬렉션 삭제 -----------------
def delete_old_collections(prefix):
    # completed_exchanges_ 컬렉션은 3일 전부터 삭제, failed_exchanges_와 failed_pings_는 7일 전부터 삭제
    if prefix == "completed_exchanges_":
        retention_days = COMPLETED_EXCHANGES_RETENTION_DAYS
    elif prefix == "failed_exchanges_" or prefix == "failed_pings_":
        retention_days = FAILED_EXCHANGES_RETENTION_DAYS
    else:
        retention_days = COMPLETED_EXCHANGES_RETENTION_DAYS
    
    cutoff_date = kst - timedelta(days=retention_days)
    cutoff_str = cutoff_date.strftime("%Y%m%d")
    logger.info(f"🗑️ 오래된 컬렉션 정리 시작 (prefix: {prefix}, retention: {retention_days}일, cutoff: {cutoff_str})")
    
    deleted_count = 0
    total_docs_deleted = 0
    
    try:
        # Firestore에서 컬렉션 목록 가져오기
        collections = db.collections()
        
        for col in collections:
            col_id = col.id
                
            # prefix로 시작하는 컬렉션만 처리
            if not col_id.startswith(prefix):
                continue
            
            # tickers, coins 컬렉션은 삭제하지 않음
            if col_id in ['tickers', 'coins']:
                continue
                
            # 날짜 부분 추출 (예: failed_exchanges_20250904 -> 20250904)
            # prefix 뒤의 날짜 부분만 추출
            date_part = col_id[len(prefix):]
            
            # 날짜 형식 검증 (8자리 숫자)
            if len(date_part) == 8 and date_part.isdigit():
                if date_part <= cutoff_str:  # cutoff 날짜보다 이전만 삭제
                    try:
                        logger.info(f"🔄 {col_id} 컬렉션 삭제 시작 (날짜: {date_part})")
                        
                        # 배치 삭제 방식으로 변경
                        doc_count = 0
                        batch = db.batch()
                        batch_size = 0
                        
                        # 컬렉션의 모든 문서 가져오기
                        for doc in col.stream():
                            batch.delete(doc.reference)
                            doc_count += 1
                            batch_size += 1
                            
                            # 배치 크기 제한에 도달하면 커밋
                            if batch_size >= MAX_BATCH_SIZE:
                                batch.commit()
                                logger.info(f"🔄 배치 삭제 진행: {col_id} ({doc_count}개 문서)")
                                batch = db.batch()
                                batch_size = 0
                        
                        # 남은 문서들 커밋
                        if batch_size > 0:
                            batch.commit()
                        
                        total_docs_deleted += doc_count
                        logger.info(f"✅ 오래된 컬렉션 삭제 완료: {col_id} ({doc_count}개 문서)")
                        deleted_count += 1
                        
                    except Exception as e:
                        logger.error(f"❌ 컬렉션 삭제 실패: {col_id} - {e}")
                        # 개별 문서 삭제로 폴백 시도
                        try:
                            logger.info(f"🔄 개별 문서 삭제로 폴백 시도: {col_id}")
                            doc_count = 0
                            for doc in col.limit(FALLBACK_LIMIT).stream():
                                doc.reference.delete()
                                doc_count += 1
                            logger.info(f"✅ 폴백 삭제 성공: {col_id} ({doc_count}개 문서)")
                            total_docs_deleted += doc_count
                            deleted_count += 1
                        except Exception as fallback_error:
                            logger.error(f"❌ 폴백 삭제도 실패: {col_id} - {fallback_error}")
                else:
                    logger.debug(f"⏭️ {col_id} 컬렉션은 보관 기간 내 ({date_part} > {cutoff_str})")
            else:
                logger.warning(f"⚠️ 잘못된 날짜 형식: {col_id} (날짜 부분: {date_part})")
    
        logger.info(f"✅ 오래된 컬렉션 정리 완료: {deleted_count}개 컬렉션, {total_docs_deleted}개 문서 삭제")
        
    except Exception as e:
        logger.error(f"❌ 컬렉션 목록 조회 실패: {e}")
        logger.info(f"✅ 처리 완료: {deleted_count}개 컬렉션, {total_docs_deleted}개 문서 삭제")

# ----------------- tickers, coins 컬렉션에서 오래된 문서 삭제 -----------------
def delete_old_documents_from_collections():
    """tickers, coins 컬렉션에서 status의 버전 기준으로 보관 기간이 지난 문서들을 삭제"""
    logger.info("🗑️ tickers, coins 컬렉션에서 오래된 문서 삭제 시작")
    
    try:
        # status 컬렉션에서 버전 정보 확인
        status_ref = db.collection('status').document('batch')
        status_data = status_ref.get().to_dict()
        
        tickers_version = status_data.get('tickers_version', '')
        coins_version = status_data.get('coins_version', '')
        
        # tickers는 100일, coins는 14일 전부터 삭제
        tickers_cutoff_str = None
        coins_cutoff_str = None
        
        if tickers_version:
            try:
                tickers_version_date = datetime.strptime(tickers_version, '%Y%m%d')
                tickers_cutoff_date = tickers_version_date - timedelta(days=TICKERS_RETENTION_DAYS)
                tickers_cutoff_str = tickers_cutoff_date.strftime('%Y%m%d')
            except ValueError:
                logger.error(f"❌ tickers_version 형식 오류: {tickers_version}")
        
        if coins_version:
            try:
                coins_version_date = datetime.strptime(coins_version, '%Y%m%d')
                coins_cutoff_date = coins_version_date - timedelta(days=COINS_RETENTION_DAYS)
                coins_cutoff_str = coins_cutoff_date.strftime('%Y%m%d')
            except ValueError:
                logger.error(f"❌ coins_version 형식 오류: {coins_version}")
        
        logger.info(f"🗑️ 컬렉션 정리 기준 - tickers: {tickers_version} → {tickers_cutoff_str}, coins: {coins_version} → {coins_cutoff_str}")
        
        collections_to_clean = []
        
        if tickers_cutoff_str:
            collections_to_clean.append({'name': 'tickers', 'cutoff': tickers_cutoff_str, 'version': tickers_version})
        
        if coins_cutoff_str:
            collections_to_clean.append({'name': 'coins', 'cutoff': coins_cutoff_str, 'version': coins_version})
        
        if not collections_to_clean:
            logger.warning("⚠️ 정리할 컬렉션이 없습니다 (버전 정보 없음)")
            return 0
        
        total_deleted = 0
        
        for collection_info in collections_to_clean:
            collection_name = collection_info['name']
            cutoff_str = collection_info['cutoff']
            version = collection_info['version']
            
            try:
                collection_ref = db.collection(collection_name)
                deleted_count = 0
                batch = db.batch()
                batch_size = 0
                
                # 컬렉션의 모든 문서를 스트림으로 가져와서 timestamp 확인
                for doc in collection_ref.stream():
                    doc_data = doc.to_dict()
                    doc_timestamp = doc_data.get('timestamp', '')
                    
                    # timestamp가 cutoff 날짜보다 이전이면 삭제 대상
                    if doc_timestamp and doc_timestamp <= cutoff_str:
                        batch.delete(doc.reference)
                        deleted_count += 1
                        batch_size += 1
                        
                        # 배치 크기 제한에 도달하면 커밋
                        if batch_size >= MAX_BATCH_SIZE:
                            batch.commit()
                            logger.info(f"🔄 {collection_name} 배치 삭제 진행: {deleted_count}개 문서")
                            batch = db.batch()
                            batch_size = 0
                
                # 남은 문서들 커밋
                if batch_size > 0:
                    batch.commit()
                
                logger.info(f"🗑️ {collection_name} 컬렉션에서 오래된 문서 삭제: {deleted_count}개 (기준: {version}, cutoff: {cutoff_str})")
                total_deleted += deleted_count
                
            except Exception as e:
                logger.error(f"❌ {collection_name} 컬렉션 문서 삭제 실패: {e}")
                # 개별 문서 삭제로 폴백 시도
                try:
                    logger.info(f"🔄 {collection_name} 개별 문서 삭제로 폴백 시도")
                    collection_ref = db.collection(collection_name)
                    fallback_deleted = 0
                    
                    for doc in collection_ref.limit(FALLBACK_LIMIT).stream():  # 제한된 개수로 시도
                        doc_data = doc.to_dict()
                        doc_timestamp = doc_data.get('timestamp', '')
                        
                        if doc_timestamp and doc_timestamp <= cutoff_str:
                            doc.reference.delete()
                            fallback_deleted += 1
                    
                    logger.info(f"✅ {collection_name} 폴백 삭제 성공: {fallback_deleted}개")
                    total_deleted += fallback_deleted
                    
                except Exception as fallback_error:
                    logger.error(f"❌ {collection_name} 폴백 삭제도 실패: {fallback_error}")
        
        logger.info(f"✅ tickers, coins 컬렉션 오래된 문서 정리 완료: 총 {total_deleted}개 삭제")
        return total_deleted
        
    except Exception as e:
        logger.error(f"❌ 컬렉션 문서 삭제 실패: {e}")
        return 0


# ----------------- 한국어 키워드 생성 함수 -----------------
_kr_market_cache = {}

def get_korean_keywords(exchange_id, base, target):
    """한국 거래소(upbit, bithumb)의 경우 한국어 키워드 생성 (KRW 페어만)"""
    if exchange_id not in ['upbit', 'bithumb'] or target != 'KRW':
        return []
    
    try:
        # API URL 설정
        if exchange_id == 'upbit':
            api_url = "https://api.upbit.com/v1/market/all"
        else:  # bithumb
            api_url = "https://api.bithumb.com/v1/market/all?isDetails=false"
        
        # API 호출
        cache_key = api_url
        raw = _kr_market_cache.get(cache_key)
        if raw is None:
            response = requests.get(api_url, timeout=API_TIMEOUT)
            response.raise_for_status()
            raw = response.json()
            _kr_market_cache[cache_key] = raw
        # Upbit: list, Bithumb: {data: [...]}
        if isinstance(raw, dict) and 'data' in raw:
            market_data = raw.get('data') or []
        else:
            market_data = raw if isinstance(raw, list) else []
        
        # KRW 페어는 API의 market 형식이 target-base 이므로 'KRW-{base}'로 매칭
        market_pattern = f"KRW-{base}"
        
        korean_name = None
        for market_item in market_data:
            try:
                market_field = market_item.get('market')
                if market_field == market_pattern:
                    korean_name = (market_item.get('korean_name') or '').strip()
                    break
            except AttributeError:
                # market_item가 dict가 아닐 경우 방어
                continue
        
        if not korean_name:
            logger.debug(f"⚠️ {exchange_id}에서 {base}-{target}에 대한 한국어 이름을 찾을 수 없음")
            return []
        
        # 한국어 키워드 생성 (첫 번째 문자부터 시작)
        kr_keywords = [korean_name[0:i+1] for i in range(len(korean_name))]
        
        logger.debug(f"✅ {exchange_id} {base}-{target} 한국어 키워드 생성: {kr_keywords}")
        return kr_keywords
        
    except Exception as e:
        logger.warning(f"⚠️ {exchange_id} 한국어 키워드 생성 실패: {e}")
        return []

# ----------------- 거래소 API 상태 확인 함수 -----------------
def check_exchange_api_status(exchange_id: str, base: str = 'BTC', target: str = 'USDT') -> Dict:
    """거래소 API 상태 확인 (응답 시간 및 상태 코드 포함)"""
    url = get_exchange_api_url(exchange_id, base, target)
    
    if not url:
        return {
            'exchange_id': exchange_id,
            'status': 'error',
            'error': f'Unsupported exchange: {exchange_id}',
            'url': None,
            'response_time_ms': None,
            'status_code': None,
            'timestamp': kst.isoformat()
        }
    
    try:
        start_time = time.time()
        # 일반적인 User-Agent와 Accept 헤더 설정
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Accept': 'application/json',
            'Accept-Language': 'en-US,en;q=0.9'
        }
        response = requests.get(url, timeout=API_TIMEOUT, headers=headers)
        response_time = (time.time() - start_time) * 1000  # 밀리초
        
        # 응답 상태 확인
        if response.status_code == 200:
            # 응답 데이터 유효성 간단 체크
            try:
                data = response.json()
                # 거래소별 응답 형식 확인
                has_data = False
                if isinstance(data, list) and len(data) > 0:
                    has_data = True
                elif isinstance(data, dict):
                    # dict 형식 응답 체크
                    if 'data' in data or 'result' in data or 'tickers' in data:
                        has_data = True
                
                if has_data:
                    return {
                        'exchange_id': exchange_id,
                        'status': 'success',
                        'url': url,
                        'response_time_ms': round(response_time, 2),
                        'status_code': response.status_code,
                        'timestamp': kst.isoformat()
                    }
                else:
                    return {
                        'exchange_id': exchange_id,
                        'status': 'error',
                        'error': 'Empty or invalid response data',
                        'url': url,
                        'response_time_ms': round(response_time, 2),
                        'status_code': response.status_code,
                        'timestamp': kst.isoformat()
                    }
            except json.JSONDecodeError:
                return {
                    'exchange_id': exchange_id,
                    'status': 'error',
                    'error': 'Invalid JSON response',
                    'url': url,
                    'response_time_ms': round(response_time, 2),
                    'status_code': response.status_code,
                    'timestamp': kst.isoformat()
                }
        elif response.status_code == 403:
            # 403 Forbidden: Rate limit 또는 접근 제한
            error_msg = f'HTTP 403 (Forbidden - Rate limit or access restriction)'
            return {
                'exchange_id': exchange_id,
                'status': 'error',
                'error': error_msg,
                'url': url,
                'response_time_ms': round(response_time, 2),
                'status_code': response.status_code,
                'timestamp': kst.isoformat()
            }
        else:
            return {
                'exchange_id': exchange_id,
                'status': 'error',
                'error': f'HTTP {response.status_code}',
                'url': url,
                'response_time_ms': round(response_time, 2),
                'status_code': response.status_code,
                'timestamp': kst.isoformat()
            }
            
    except requests.exceptions.Timeout:
        return {
            'exchange_id': exchange_id,
            'status': 'error',
            'error': 'Request timeout',
            'url': url,
            'response_time_ms': None,
            'status_code': None,
            'timestamp': kst.isoformat()
        }
    except requests.exceptions.ConnectionError:
        return {
            'exchange_id': exchange_id,
            'status': 'error',
            'error': 'Connection error',
            'url': url,
            'response_time_ms': None,
            'status_code': None,
            'timestamp': kst.isoformat()
        }
    except Exception as e:
        return {
            'exchange_id': exchange_id,
            'status': 'error',
            'error': str(e),
            'url': url,
            'response_time_ms': None,
            'status_code': None,
            'timestamp': kst.isoformat()
        }

# ----------------- 거래소 API 상태 일괄 확인 및 저장 -----------------
def check_all_exchange_apis(base: str = 'BTC', target: str = 'USDT') -> Dict:
    """모든 거래소 API 상태 확인 및 실패한 경우만 failed_pings 컬렉션에 저장"""
    logger.info(f"🔄 거래소 API 상태 확인 시작 (base={base}, target={target})")
    
    # 19개 거래소 목록 (상수 사용)
    exchange_ids = SELECTED_EXCHANGE_IDS
    
    ping_results = {}
    success_count = 0
    error_count = 0
    
    for exchange_id in exchange_ids:
        logger.info(f"📡 {exchange_id} API 상태 확인 중...")
        # bithumb과 upbit만 BTC-KRW로, 나머지는 기본값 사용
        if exchange_id in ['bithumb', 'upbit']:
            result = check_exchange_api_status(exchange_id, 'BTC', 'KRW')
        else:
            result = check_exchange_api_status(exchange_id, base, target)
        ping_results[exchange_id] = result
        
        if result['status'] == 'success':
            success_count += 1
            logger.info(f"✅ {exchange_id}: 성공 ({result['response_time_ms']}ms)")
        else:
            error_count += 1
            error_msg = result.get('error', 'Unknown error')
            # 403 에러는 경고로 처리 (치명적이지 않음)
            if result.get('status_code') == 403:
                logger.warning(f"⚠️ {exchange_id}: HTTP 403 (접근 제한 또는 Rate Limit) - {error_msg}")
            else:
                logger.warning(f"❌ {exchange_id}: 실패 - {error_msg}")
        
        # API Rate Limit 방지를 위한 짧은 대기
        time.sleep(PING_DELAY)
    
    # failed_pings 컬렉션에 실패한 거래소만 저장
    if error_count > 0:
        try:
            failed_pings_count = 0
            for exchange_id, result in ping_results.items():
                if result['status'] != 'success':
                    # 실패한 거래소 정보 저장
                    failed_ping_data = {
                        'exchange_id': exchange_id,
                        'status': result['status'],
                        'error': result.get('error', 'Unknown error'),
                        'url': result.get('url'),
                        'response_time_ms': result.get('response_time_ms'),
                        'status_code': result.get('status_code'),
                        'timestamp': result.get('timestamp', kst.isoformat()),
                        'date': kst.strftime("%Y%m%d"),
                        'base': base,
                        'target': target
                    }
                    
                    # failed_pings 컬렉션에 저장
                    db.collection(failed_pings_collection).document(exchange_id).set(failed_ping_data)
                    failed_pings_count += 1
            
            logger.info(f"✅ failed_pings 컬렉션에 {failed_pings_count}개 실패 거래소 저장 완료")
            
        except Exception as e:
            logger.error(f"❌ failed_pings 컬렉션 저장 실패: {e}")
    
    return {
        'success_count': success_count,
        'error_count': error_count,
        'results': ping_results
    }

# ----------------- CoinGecko API를 사용한 거래소 티커/페어 수집 -----------------
def collect_exchange_tickers():
    # 작업 시작 시 new_tickers만 false로 설정 (기존 필드 유지)
    try:
        batch_status_ref = db.collection('status').document('batch')
        batch_status_ref.set({
            "new_tickers": False,
            "last_updated": kst.isoformat()
        }, merge=True)
        logger.info("🔄 tickers 수집 시작 - new_tickers: false")
    except Exception as e:
        logger.error(f"❌ batch_status 초기화 실패: {e}")
    
    delete_old_collections("completed_exchanges_")  # completed_exchanges_날짜 컬렉션만 삭제
    delete_old_documents_from_collections()  # tickers, coins 컬렉션에서 오래된 문서 삭제
    
    # CoinGecko API를 통해 상위 거래소 리스트 가져오기 (여러 페이지 확인)
    logger.info("🔄 CoinGecko API를 통해 거래소 리스트 수집 중...")
    
    all_exchanges = []
    page = 1
    
    while page <= COINGECKO_MAX_PAGES:
        url = f"https://api.coingecko.com/api/v3/exchanges?per_page={COINGECKO_PER_PAGE}&page={page}"
        logger.info(f"📄 페이지 {page} 수집 중...")
        
        try:
            response = requests.get(url)
            response.raise_for_status()
            page_exchanges = response.json()
            
            if not page_exchanges:
                logger.info(f"📄 페이지 {page}에 거래소가 없음. 수집 종료")
                break
                
            all_exchanges.extend(page_exchanges)
            logger.info(f"📊 페이지 {page}에서 {len(page_exchanges)}개 거래소 수집")
            
            # 페이지 간 대기
            if page < COINGECKO_MAX_PAGES:
                time.sleep(COINGECKO_PAGE_DELAY)
            
            page += 1
            
        except Exception as page_error:
            logger.error(f"❌ 페이지 {page} 수집 실패: {page_error}")
            break
    
    exchanges = all_exchanges
    logger.info(f"📊 총 {len(exchanges)}개 거래소 수집 완료")
    
    try:
        # trust_score_rank 기준으로 정렬 (낮은 순위가 상위)
        # trust_score_rank가 None인 경우 999로 처리
        sorted_exchanges = sorted(exchanges, key=lambda x: x.get('trust_score_rank') or 999, reverse=False)
        
        # country가 null인 거래소는 제외하되, kucoin은 예외로 포함
        filtered_exchanges = []
        excluded_count = 0
        
        for exchange in sorted_exchanges:
            country = exchange.get('country')
            exchange_id = exchange.get('id')
            
            # country가 null이 아니거나, kucoin인 경우만 포함
            if country is not None or exchange_id == 'kucoin':
                filtered_exchanges.append(exchange)
            else:
                excluded_count += 1
        
        logger.info(f"🔍 필터링 결과: {len(filtered_exchanges)}개 거래소 포함, {excluded_count}개 제외")
        
        # 선별된 거래소 목록 사용 (상수)
        exchanges_ids = SELECTED_EXCHANGE_IDS
        
        # exchanges_ids 리스트 순서대로 거래소 정렬
        exchanges_detail = []
        for exchange_id in exchanges_ids:
            for exchange in filtered_exchanges:
                if exchange.get('id') == exchange_id:
                    exchanges_detail.append(exchange)
                    break
        
        if len(exchanges_detail) == 0:
            logger.error(f"❌ 선별된 거래소를 찾을 수 없음: {exchanges_ids}")
            return [], [], []
        
        # exchanges_ids 리스트 순서대로 trust_score_rank를 1부터 순차적으로 재부여
        for i, exchange in enumerate(exchanges_detail):
            exchange['trust_score_rank'] = i + 1
        
        logger.info(f"✅ 선별된 {len(exchanges_detail)}개 거래소 리스트 수집 완료: {[ex.get('id') for ex in exchanges_detail]}")
        
    except Exception as e:
        logger.error(f"❌ 거래소 리스트 수집 실패: {e}")
        return [], [], []

    # ----- 샤딩 적용 (기본적으로 모든 거래소 처리) -----
    shard_count = int(os.getenv('SHARD_COUNT', '1'))  # 기본값 1 (모든 거래소 처리)
    shard_index = int(os.getenv('SHARD_INDEX', '0'))
    
    # 샤딩에 따라 처리할 거래소 선택
    shard_exchanges = []
    for i, exchange in enumerate(exchanges_detail):
        if i % shard_count == shard_index:
            shard_exchanges.append(exchange)
    
    logger.info(f"🎯 처리 대상 거래소 수: {len(shard_exchanges)} (shard {shard_index}/{shard_count})")
    
    all_exchange_data = []
    completed_exchanges = []
    failed_exchanges = []
    
    for i, exchange in enumerate(shard_exchanges):
        exchange_id = exchange["id"]
        exchange_name = exchange["name"]
        trust_score_rank = exchange.get('trust_score_rank', 999)
        exchange_image = exchange.get('image', '')
        exchange_url = exchange.get('url', '')
        exchange_country = exchange.get('country', '')
        
        logger.info(f"🔄 {i+1}번째 거래소 처리 중: {exchange_id} ({exchange_name})")
        
        try:
            # 거래소별 티커/페어 데이터 가져오기 (페이징 적용)
            all_tickers = []
            page = 1
            exchange_collection_completed = False
            
            while page <= COINGECKO_TICKER_MAX_PAGES and not exchange_collection_completed:
                ticker_url = f"https://api.coingecko.com/api/v3/exchanges/{exchange_id}/tickers?page={page}"
                
                # Upbit 전용 대기 시간 적용
                if exchange_id == 'upbit':
                    time.sleep(UPBIT_PAGE_DELAY)
                
                # 페이지 수집 재시도 로직
                page_success = False
                retry_count = 0
                
                while retry_count <= MAX_RETRIES and not page_success:
                    try:
                        if retry_count > 0:
                            logger.warning(f"⚠️ {exchange_id} 페이지 {page} 재시도 {retry_count}/{MAX_RETRIES}")
                        
                        response = requests.get(ticker_url)
                        response.raise_for_status()
                        data = response.json()
                        
                        page_tickers = data.get("tickers", [])
                        if not page_tickers:
                            exchange_collection_completed = True
                            page_success = True
                            break
                        
                        all_tickers.extend(page_tickers)
                        
                        # 마지막 페이지인지 확인 (페이지당 최대 티커 수 미만이면 마지막 페이지)
                        if len(page_tickers) < COINGECKO_TICKER_PER_PAGE:
                            exchange_collection_completed = True
                            page_success = True
                            break
                        
                        page_success = True
                        page += 1
                        
                        # 페이지 간 대기
                        if page <= COINGECKO_TICKER_MAX_PAGES and not exchange_collection_completed:
                            if exchange_id == 'upbit':
                                time.sleep(UPBIT_PAGE_INTERVAL)
                                # 4페이지마다 추가 대기
                                if page % 4 == 0:
                                    time.sleep(UPBIT_PAGE_EXTRA_DELAY)
                            else:
                                time.sleep(OTHER_EXCHANGE_PAGE_DELAY)
                                # 5페이지마다 추가 대기
                                if page % 5 == 0:
                                    time.sleep(OTHER_EXCHANGE_PAGE_EXTRA_DELAY)
                        
                    except Exception as page_error:
                        retry_count += 1
                        if retry_count <= MAX_RETRIES:
                            logger.warning(f"⚠️ {exchange_id} 페이지 {page} 수집 실패 (시도 {retry_count}/{MAX_RETRIES + 1}): {page_error}")
                            # 재시도 간 대기
                            if exchange_id == 'upbit':
                                time.sleep(UPBIT_PAGE_DELAY * 2)
                            else:
                                time.sleep(OTHER_EXCHANGE_PAGE_DELAY)
                        else:
                            logger.error(f"❌ {exchange_id} 페이지 {page} 최종 실패 (최대 재시도 횟수 초과): {page_error}")
                            
                            # 실패한 페이지 정보를 failed_exchanges에 기록
                            failed_page_data = {
                                'exchange_id': exchange_id,
                                'exchange_name': exchange_name,
                                'exchange_image': exchange_image,
                                'exchange_url': exchange_url,
                                'exchange_country': exchange_country,
                                'trust_score_rank': trust_score_rank,
                                'error': f'Page {page} collection failed after {MAX_RETRIES} retries: {str(page_error)}',
                                'failed_page': page,
                                'timestamp': kst.strftime("%Y%m%d")
                            }
                            
                            # failed_exchanges에 추가
                            failed_exchanges.append(failed_page_data)
                            
                            # Firestore에 저장
                            db.collection(failed_collection).document(f"{exchange_id}_page_{page}").set(failed_page_data)
                            
                            # 재시도 실패 시 해당 거래소 수집 중단하고 다음 거래소로 넘어감
                            logger.error(f"❌ {exchange_id} 페이지 {page} 재시도 실패로 인해 거래소 수집 중단")
                            exchange_collection_completed = True
                            break
            
            if not all_tickers:
                logger.warning(f"⚠️ {exchange_id} 티커/페어 없음")
                failed_exchange_data = {
                    'exchange_id': exchange_id,
                    'exchange_name': exchange_name,
                    'exchange_image': exchange_image,
                    'exchange_url': exchange_url,
                    'exchange_country': exchange_country,
                    'trust_score_rank': trust_score_rank,
                    'error': 'No tickers available',
                    'timestamp': kst.strftime("%Y%m%d")
                }
                failed_exchanges.append(failed_exchange_data)
                
                # 실패한 거래소 정보를 Firestore에 저장
                db.collection(failed_collection).document(exchange_id).set(failed_exchange_data)
                continue
            
            logger.info(f"📊 {exchange_id} 총 {len(all_tickers)}개 티커 수집 완료")
            
            processed_pairs = 0
            batch = db.batch()
            batch_size = 0
            
            for ticker in all_tickers:
                try:
                    base = ticker.get('base', '').strip().upper()
                    target = ticker.get('target', '').strip().upper()
                    coin_id = ticker.get('coin_id', '')
                    trade_url = ticker.get('trade_url', '')
                    
                    if not base or not target:
                        logger.debug(f"⚠️ {exchange_id} 유효하지 않은 티커 건너뜀: base='{base}', target='{target}'")
                        continue
                    
                    # 문서 ID 생성: {exchange_id}_{base}_{target} (날짜 제거)
                    doc_id = f"{exchange_id}_{base}_{target}"
                    
                    # 검색용 키워드 생성 (첫 번째 문자부터 시작)
                    pair_no_slash = f"{base}{target}"
                    keywords = [pair_no_slash[0:i+1] for i in range(len(pair_no_slash))]
                    
                    # 중복 체크를 위한 로깅
                    logger.debug(f"📝 {exchange_id} 티커 처리: {base}_{target}")
                    
                    # 배치에 추가할 데이터 준비
                    ticker_data = {
                        "exchange_id": exchange_id,
                        "exchange_name": exchange_name,
                        "exchange_image": exchange_image,
                        "exchange_url": exchange_url,
                        "exchange_country": exchange_country,
                        "base": base,
                        "target": target,
                        "coin_id": coin_id,
                        "trade_url": trade_url,
                        "keywords": keywords,
                        "timestamp": kst.strftime("%Y%m%d"),
                        "trust_score_rank": trust_score_rank,
                        "source": "coingecko"
                    }
                    
                    # 배치에 추가
                    doc_ref = db.collection(tickers_collection).document(doc_id)
                    batch.set(doc_ref, ticker_data)
                    
                    all_exchange_data.append({
                        "exchange_id": exchange_id,
                        "exchange_name": exchange_name,
                        "exchange_image": exchange_image,
                        "exchange_url": exchange_url,
                        "exchange_country": exchange_country,
                        "base": base,
                        "target": target,
                        "coin_id": coin_id,
                        "trade_url": trade_url,
                        "trust_score_rank": trust_score_rank
                    })
                    processed_pairs += 1
                    batch_size += 1
                    
                    # 배치 크기 제한에 도달하면 커밋
                    if batch_size >= MAX_BATCH_SIZE:
                        try:
                            batch.commit()
                            logger.debug(f"✅ {exchange_id} 배치 커밋 성공: {batch_size}개")
                        except Exception as commit_error:
                            logger.error(f"❌ {exchange_id} 배치 커밋 실패: {commit_error}")
                        batch = db.batch()
                        batch_size = 0
                    
                except Exception as e:
                    logger.warning(f"⚠️ {exchange_id} 티커 처리 오류: {e}")
                    continue
            
            # 남은 문서들 커밋
            if batch_size > 0:
                try:
                    batch.commit()
                    logger.debug(f"✅ {exchange_id} 최종 배치 커밋 성공: {batch_size}개")
                except Exception as final_commit_error:
                    logger.error(f"❌ {exchange_id} 최종 배치 커밋 실패: {final_commit_error}")
            
            # 쿼리 지연 대응을 위한 대기
            time.sleep(QUERY_DELAY)
            
            # 실제 저장된 문서 수 확인 (안전한 방식)
            actual_saved_count = 0
            try:
                # 단일 필드 쿼리로 변경 (인덱스 문제 방지)
                docs = db.collection(tickers_collection).where('exchange_id', '==', exchange_id).stream()
                for doc in docs:
                    doc_data = doc.to_dict()
                    if doc_data.get('timestamp') == kst.strftime("%Y%m%d"):
                        actual_saved_count += 1
            except Exception as count_error:
                logger.warning(f"⚠️ {exchange_id} 문서 수 확인 실패: {count_error}")
                # 실패 시 처리된 수를 사용
                actual_saved_count = processed_pairs
            
            # 데이터 불일치 로깅
            if actual_saved_count != processed_pairs:
                logger.warning(f"⚠️ {exchange_id} 데이터 불일치: 처리 {processed_pairs}개, 저장 {actual_saved_count}개 (차이: {processed_pairs - actual_saved_count}개)")
            
            logger.info(f"📊 {exchange_id} 처리 완료: {actual_saved_count}개 저장")
            
            completed_exchanges.append({
                'exchange_id': exchange_id,
                'exchange_name': exchange_name,
                'exchange_image': exchange_image,
                'exchange_url': exchange_url,
                'exchange_country': exchange_country,
                'trust_score_rank': trust_score_rank,
                'pairs_count': actual_saved_count,  # 실제 저장된 수 사용
                'timestamp': kst.strftime("%Y%m%d")
            })
            
            # 성공한 거래소 정보 저장
            db.collection(completed_collection).document(exchange_id).set({
                "exchange_id": exchange_id,
                "exchange_name": exchange_name,
                "exchange_image": exchange_image,
                "exchange_url": exchange_url,
                "exchange_country": exchange_country,
                "trust_score_rank": trust_score_rank,
                "method": "coingecko",
                "pairs_count": actual_saved_count,  # 실제 저장된 수 사용
                "timestamp": kst.strftime("%Y%m%d"),
                "status": "success"
            })
            
            
        except Exception as e:
            logger.error(f"❌ {exchange_id} 처리 실패: {e}")
            failed_exchange_data = {
                'exchange_id': exchange_id,
                'exchange_name': exchange_name,
                'exchange_image': exchange_image,
                'exchange_url': exchange_url,
                'exchange_country': exchange_country,
                'trust_score_rank': trust_score_rank,
                'error': str(e),
                'timestamp': kst.strftime("%Y%m%d")
            }
            failed_exchanges.append(failed_exchange_data)
            
            # 실패한 거래소 정보 저장
            db.collection(failed_collection).document(exchange_id).set(failed_exchange_data)
        
        # rate limit 방지
        if exchange_id == 'upbit':
            time.sleep(UPBIT_EXCHANGE_DELAY)
        else:
            time.sleep(OTHER_EXCHANGE_DELAY)
    
    logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_exchange_data)}개 티커/페어")
    logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
    if failed_exchanges:
        logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")
    
    # 성공적으로 완료된 경우에만 batch_status 업데이트 (버전 정보 포함)
    if len(completed_exchanges) > 0:
        try:
            # 총 페이징 수집 완료 수 계산
            total_pages_collected = 0
            for exchange in completed_exchanges:
                pairs_count = exchange.get('pairs_count', 0)
                # 페이지당 평균 티커 수로 가정하여 페이지 수 추정
                estimated_pages = (pairs_count + COINGECKO_TICKER_PER_PAGE - 1) // COINGECKO_TICKER_PER_PAGE  # 올림 계산
                total_pages_collected += estimated_pages
            
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_tickers": True,
                "tickers_version": kst.strftime("%Y%m%d"),  # 성공한 경우에만 버전 업데이트
                "completed_exchanges_count": len(completed_exchanges),
                "total_pages_collected": total_pages_collected,
                "total_tickers_collected": len(all_exchange_data),
                "failed_exchanges_count": len(failed_exchanges),
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.info(f"✅ batch_status tickers 업데이트: {kst.strftime('%Y%m%d')} (버전 정보 포함)")
            logger.info(f"📊 수집 통계 - 성공: {len(completed_exchanges)}개 거래소, {total_pages_collected}개 페이지, {len(all_exchange_data)}개 티커")
            if len(failed_exchanges) > 0:
                logger.info(f"❌ 실패: {len(failed_exchanges)}개 거래소/페이지")
        except Exception as e:
            logger.error(f"❌ batch_status 업데이트 실패: {e}")
    else:
        # 완료된 거래소가 없는 경우 new_tickers만 false로 설정 (버전 정보는 변경하지 않음)
        try:
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_tickers": False,
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.warning("⚠️ 완료된 거래소가 없어 new_tickers를 false로 설정 (버전 정보 보존)")
        except Exception as e:
            logger.error(f"❌ batch_status 업데이트 실패: {e}")
    
    # tickers 작업이 성공적으로 완료된 경우, exchanges 컬렉션 생성 자동 실행
    if len(completed_exchanges) > 0:
        logger.info("🔄 tickers 작업 완료 - exchanges 컬렉션 생성 시작")
        try:
            processed_exchanges, created_documents = create_exchanges_documents()
            logger.info(f"✅ exchanges 컬렉션 생성 완료: {processed_exchanges}개 거래소, {created_documents}개 문서")
        except Exception as e:
            logger.error(f"❌ exchanges 컬렉션 생성 실패: {e}")
            # exchanges 생성 실패해도 tickers 결과는 반환
    else:
        logger.warning("⚠️ tickers 작업이 완료되지 않아 exchanges 컬렉션 생성 건너뜀")
    
    # 거래소 API 상태 확인 (tickers 작업 완료 후)
    logger.info("🔄 거래소 API 상태 확인 시작")
    try:
        ping_results = check_all_exchange_apis(base='BTC', target='USDT')
        logger.info(f"✅ 거래소 API 상태 확인 완료: 성공 {ping_results['success_count']}개, 실패 {ping_results['error_count']}개")
    except Exception as e:
        logger.error(f"❌ 거래소 API 상태 확인 실패: {e}")
        # API 상태 확인 실패해도 tickers 결과는 반환
    
    return all_exchange_data, completed_exchanges, failed_exchanges

# ----------------- coins 컬렉션에서 기존 문서 삭제 -----------------
def delete_existing_coins():
    """coins 컬렉션에서 기존 문서들을 모두 삭제"""
    logger.info("🗑️ coins 컬렉션에서 기존 문서 삭제 시작")
    
    try:
        collection_ref = db.collection(coins_collection)
        deleted_count = 0
        batch = db.batch()
        batch_size = 0
        
        # 컬렉션의 모든 문서를 스트림으로 가져와서 삭제
        for doc in collection_ref.stream():
            batch.delete(doc.reference)
            deleted_count += 1
            batch_size += 1
            
            # 배치 크기 제한에 도달하면 커밋
            if batch_size >= MAX_BATCH_SIZE_LARGE:
                batch.commit()
                logger.info(f"🔄 coins 배치 삭제 진행: {deleted_count}개 문서")
                batch = db.batch()
                batch_size = 0
        
        # 남은 문서들 커밋
        if batch_size > 0:
            batch.commit()
        
        logger.info(f"✅ coins 컬렉션에서 기존 문서 삭제 완료: {deleted_count}개")
        return deleted_count
        
    except Exception as e:
        logger.error(f"❌ coins 컬렉션 문서 삭제 실패: {e}")
        # 개별 문서 삭제로 폴백 시도
        try:
            logger.info(f"🔄 coins 개별 문서 삭제로 폴백 시도")
            collection_ref = db.collection(coins_collection)
            fallback_deleted = 0
            
            for doc in collection_ref.limit(100).stream():  # 제한된 개수로 시도
                doc.reference.delete()
                fallback_deleted += 1
            
            logger.info(f"✅ coins 폴백 삭제 성공: {fallback_deleted}개")
            return fallback_deleted
            
        except Exception as fallback_error:
            logger.error(f"❌ coins 폴백 삭제도 실패: {fallback_error}")
            return 0

# ----------------- CoinGecko 데이터 재시도 호출 -----------------
def get_with_retry(url, params, retries=COINGECKO_RETRIES, backoff_factor=COINGECKO_BACKOFF_FACTOR, initial_delay=COINGECKO_INITIAL_DELAY):
    delay = initial_delay
    for attempt in range(retries):
        try:
            response = requests.get(url, params=params, timeout=COINGECKO_RETRY_TIMEOUT)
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
    # 작업 시작 시 new_coins만 false로 설정 (기존 필드 유지)
    try:
        batch_status_ref = db.collection('status').document('batch')
        batch_status_ref.set({
            "new_coins": False,
            "last_updated": kst.isoformat()
        }, merge=True)
        logger.info("🔄 coins 수집 시작 - new_coins: false")
    except Exception as e:
        logger.error(f"❌ batch_status 초기화 실패: {e}")
    
    # coins 컬렉션에서 기존 문서들을 모두 삭제
    delete_existing_coins()
    
    url_cg = "https://api.coingecko.com/api/v3/coins/markets"
    params_cg = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": COINGECKO_COIN_PER_PAGE,
        "page": 1,
        "sparkline": False
    }

    processed_count = 0
    for page in range(1, COINGECKO_COIN_MAX_PAGES + 1):
        params_cg["page"] = page
        data = get_with_retry(url_cg, params_cg)
        if not data:
            break
        for c in data:
            # market_cap_rank를 4자리 숫자 형식의 문서 ID로 사용 (0001~2000)
            market_cap_rank = c.get("market_cap_rank") 
            if market_cap_rank:
                # 필요한 필드만 저장 (timestamp 추가, symbol은 대문자로, 24h 변동 필드 제외)
                coin_data = {
                    "id": c.get("id"),
                    "symbol": c.get("symbol", "").upper(),
                    "name": c.get("name"),
                    "image": c.get("image"),
                    "current_price": c.get("current_price"),
                    "market_cap": c.get("market_cap"),
                    "market_cap_rank": c.get("market_cap_rank"),
                    "fully_diluted_valuation": c.get("fully_diluted_valuation"),
                    "circulating_supply": c.get("circulating_supply"),
                    "total_supply": c.get("total_supply"),
                    "max_supply": c.get("max_supply"),
                    "ath": c.get("ath"),
                    "ath_change_percentage": c.get("ath_change_percentage"),
                    "ath_date": c.get("ath_date"),
                    "atl": c.get("atl"),
                    "atl_change_percentage": c.get("atl_change_percentage"),
                    "atl_date": c.get("atl_date"),
                    "roi": c.get("roi"),
                    "last_updated": c.get("last_updated"),
                    "timestamp": kst.strftime("%Y%m%d")
                }
                
                # 4자리 숫자 형식으로 문서 ID 생성
                doc_id = f"{market_cap_rank:04d}_{kst.strftime('%Y%m%d')}"
                # Firestore에 저장
                db.collection(coins_collection).document(str(doc_id)).set(coin_data)
                processed_count += 1
        logger.info(f"✅ Page {page} 처리 완료: {processed_count}개 코인 저장")
        time.sleep(COINGECKO_COIN_PAGE_DELAY)
    
    # 성공적으로 완료된 경우에만 batch_status 업데이트 (버전 정보 포함)
    if processed_count > 0:
        try:
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_coins": True,
                "coins_version": kst.strftime("%Y%m%d"),  # 성공한 경우에만 버전 업데이트
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.info(f"✅ batch_status coins_version 업데이트: {kst.strftime('%Y%m%d')} (성공: {processed_count}개, 버전 정보 포함)")
        except Exception as e:
            logger.error(f"❌ batch_status 업데이트 실패: {e}")
    else:
        # 처리된 코인이 없는 경우 new_coins만 false로 설정 (버전 정보는 변경하지 않음)
        try:
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_coins": False,
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.warning("⚠️ 처리된 코인이 없어 new_coins를 false로 설정 (버전 정보 보존)")
        except Exception as e:
            logger.error(f"❌ batch_status 업데이트 실패: {e}")
        
    return processed_count


# ----------------- exchanges 컬렉션 생성 함수 -----------------
def create_exchanges_documents():
    """Create exchanges collection documents from tickers collection"""
    # 작업 시작 시 new_exchanges만 false로 설정 (기존 필드 유지)
    try:
        batch_status_ref = db.collection('status').document('batch')
        batch_status_ref.set({
            "new_exchanges": False,
            "last_updated": kst.isoformat()
        }, merge=True)
        logger.info("🔄 exchanges 변환 시작 - new_exchanges: false")
    except Exception as e:
        logger.error(f"❌ batch_status 초기화 실패: {e}")
    
    # tickers 컬렉션에서 거래소별로 데이터 수집
    logger.info("🔄 tickers 컬렉션에서 거래소별 데이터 수집 시작")
    
    try:
        # 거래소별로 그룹화
        exchanges_data = {}
        
        # tickers 컬렉션의 모든 문서 스트림
        tickers_ref = db.collection(tickers_collection)
        for doc in tickers_ref.stream():
            doc_data = doc.to_dict()
            exchange_id = doc_data.get('exchange_id')
            
            if not exchange_id:
                continue
            
            if exchange_id not in exchanges_data:
                exchanges_data[exchange_id] = {
                    'exchange_id': exchange_id,
                    'exchange_name': doc_data.get('exchange_name', ''),
                    'exchange_image': doc_data.get('exchange_image', ''),
                    'exchange_url': doc_data.get('exchange_url', ''),
                    'exchange_country': doc_data.get('exchange_country', ''),
                    'trust_score_rank': doc_data.get('trust_score_rank', 999),
                    'timestamp': kst.strftime("%Y%m%d"),
                    'source': 'coingecko',
                    'tickers': {}
                }
            
            # 티커 페어 정보 추가
            base = doc_data.get('base', '')
            target = doc_data.get('target', '')
            if base and target:
                ticker_key = f"{base}_{target}"
                ticker_info = {
                    'coin_id': doc_data.get('coin_id', ''),
                    'base': base,
                    'target': target,
                    'trade_url': doc_data.get('trade_url', ''),
                    'keywords': doc_data.get('keywords', [])
                }

                # 한국어 키워드: tickers에 없으면 exchanges 단계에서 생성 (upbit/bithumb + KRW만)
                kr_keywords_existing = doc_data.get('kr_keywords') or []
                if kr_keywords_existing:
                    ticker_info['kr_keywords'] = kr_keywords_existing
                    ticker_info['korean_name'] = doc_data.get('korean_name', '')
                else:
                    if exchange_id in ['upbit', 'bithumb'] and target == 'KRW':
                        try:
                            kr_keywords_new = get_korean_keywords(exchange_id, base, target)
                            if kr_keywords_new:
                                ticker_info['kr_keywords'] = kr_keywords_new
                                ticker_info['korean_name'] = kr_keywords_new[-1]
                        except Exception as _:
                            pass
                
                exchanges_data[exchange_id]['tickers'][ticker_key] = ticker_info
        
        logger.info(f"📊 총 {len(exchanges_data)}개 거래소 데이터 수집 완료")
        
        # 총 tickers 개수 계산 (모든 거래소의 tickers 합산)
        total_tickers_migrated = 0
        for exchange_data in exchanges_data.values():
            total_tickers_migrated += len(exchange_data.get('tickers', {}))
        
        logger.info(f"📊 총 {total_tickers_migrated}개 tickers가 exchanges 컬렉션으로 이관 예정")
        
        # 각 거래소별로 문서 생성 (1MB 제한 고려)
        created_documents = 0
        processed_exchanges = 0
        
        for exchange_id, exchange_data in exchanges_data.items():
            exchange_name = exchange_data.get('exchange_name', exchange_id)
            tickers = exchange_data['tickers']
            ticker_count = len(tickers)
            
            logger.info(f"🔄 {exchange_id} 처리 중: {ticker_count}개 티커")
            
            # 티커를 청크로 분할 (1MB 제한 고려)
            max_tickers_per_doc = MAX_TICKERS_PER_DOC
            ticker_items = list(tickers.items())
            
            doc_number = 1
            chunk_start = 0
            
            while chunk_start < len(ticker_items):
                # 청크 크기 조정 (1MB 제한 고려)
                chunk_end = min(chunk_start + max_tickers_per_doc, len(ticker_items))
                chunk_tickers = dict(ticker_items[chunk_start:chunk_end])
                
                # 문서 크기 추정
                test_doc = {
                    **exchange_data,
                    'tickers': chunk_tickers,
                    'count': len(chunk_tickers),
                    'timestamp': kst.strftime("%Y%m%d")  # 테스트 문서에도 timestamp 추가
                }
                
                # 크기가 너무 크면 청크 크기 줄이기
                while len(str(test_doc)) > MAX_DOC_SIZE_BYTES:
                    max_tickers_per_doc = max_tickers_per_doc // 2
                    if max_tickers_per_doc < MIN_TICKERS_PER_DOC:
                        max_tickers_per_doc = MIN_TICKERS_PER_DOC
                        break
                    
                    chunk_end = min(chunk_start + max_tickers_per_doc, len(ticker_items))
                    chunk_tickers = dict(ticker_items[chunk_start:chunk_end])
                    test_doc = {
                        **exchange_data,
                        'tickers': chunk_tickers,
                        'count': len(chunk_tickers),
                        'timestamp': kst.strftime("%Y%m%d")  # 청크 조정 테스트 문서에도 timestamp 추가
                    }
                
                # 최종 문서 생성
                final_doc = {
                    **exchange_data,
                    'tickers': chunk_tickers,
                    'count': len(chunk_tickers),
                    'timestamp': kst.strftime("%Y%m%d")  # 20251029 형태로 추가
                }
                
                # 문서 ID 생성
                doc_id = f"{exchange_id}_{doc_number}_{kst.strftime('%Y%m%d')}"
                
                # Firestore에 저장
                db.collection('exchanges').document(doc_id).set(final_doc)
                created_documents += 1
                
                logger.info(f"✅ {exchange_id} 문서 {doc_number} 생성: {len(chunk_tickers)}개 티커 (ID: {doc_id})")
                
                chunk_start = chunk_end
                doc_number += 1
            
            processed_exchanges += 1
        
        # 성공적으로 완료된 경우에만 batch_status 업데이트 (버전 정보 포함)
        if created_documents > 0:
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "new_exchanges": True,
                    "exchanges_version": kst.strftime("%Y%m%d"),  # 성공한 경우에만 버전 업데이트
                    "processed_exchanges_count": processed_exchanges,
                    "created_documents_count": created_documents,
                    "total_tickers_migrated": total_tickers_migrated,  # exchanges로 이관된 총 tickers 개수
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.info(f"✅ batch_status exchanges 업데이트: {kst.strftime('%Y%m%d')} (버전 정보 포함)")
                logger.info(f"📊 변환 통계 - 처리: {processed_exchanges}개 거래소, 생성: {created_documents}개 문서, 이관: {total_tickers_migrated}개 tickers")
                
            except Exception as e:
                logger.error(f"❌ batch_status 업데이트 실패: {e}")
        else:
            # 생성된 문서가 없는 경우 new_exchanges만 false로 설정 (버전 정보는 변경하지 않음)
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "new_exchanges": False,
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.warning("⚠️ 생성된 문서가 없어 new_exchanges를 false로 설정 (버전 정보 보존)")
            except Exception as e:
                logger.error(f"❌ batch_status 업데이트 실패: {e}")
        
        return processed_exchanges, created_documents
        
    except Exception as e:
        logger.error(f"❌ exchanges 문서 생성 실패: {e}")
        return 0, 0

# ----------------- 임시: exchanges 컬렉션 즉시 삭제 함수 -----------------
def delete_all_exchanges_documents():
    """임시 함수: exchanges 컬렉션의 모든 문서를 즉시 삭제"""
    logger.info("🗑️ [임시] exchanges 컬렉션의 모든 문서 즉시 삭제 시작")
    
    try:
        collection_ref = db.collection('exchanges')
        deleted_count = 0
        batch = db.batch()
        batch_size = 0
        
        # 모든 문서를 스트림으로 가져와서 삭제
        for doc in collection_ref.stream():
            batch.delete(doc.reference)
            deleted_count += 1
            batch_size += 1
            
            # 배치 크기 제한에 도달하면 커밋
            if batch_size >= MAX_BATCH_SIZE_LARGE:
                batch.commit()
                logger.info(f"🔄 [임시] exchanges 모든 문서 배치 삭제 진행: {deleted_count}개")
                batch = db.batch()
                batch_size = 0
        
        # 남은 문서들 커밋
        if batch_size > 0:
            batch.commit()
        
        logger.info(f"✅ [임시] exchanges 컬렉션 모든 문서 삭제 완료: {deleted_count}개")
        return deleted_count
        
    except Exception as e:
        logger.error(f"❌ [임시] exchanges 컬렉션 모든 문서 삭제 실패: {e}")
        # 개별 문서 삭제로 폴백 시도
        try:
            logger.info(f"🔄 [임시] exchanges 개별 문서 삭제로 폴백 시도")
            collection_ref = db.collection('exchanges')
            fallback_deleted = 0
            
            for doc in collection_ref.limit(100).stream():  # 제한된 개수로 시도
                doc.reference.delete()
                fallback_deleted += 1
            
            logger.info(f"✅ [임시] exchanges 폴백 삭제 성공: {fallback_deleted}개")
            return fallback_deleted
            
        except Exception as fallback_error:
            logger.error(f"❌ [임시] exchanges 폴백 삭제도 실패: {fallback_error}")
            return 0

# ----------------- 기존 exchanges 삭제 함수 (복원) -----------------
def delete_old_exchanges_documents():
    """Delete exchanges documents older than exchanges_version in status (2일 전부터 삭제)"""
    logger.info("🗑️ exchanges 컬렉션에서 이전 버전 문서 삭제 시작")
    
    try:
        # status 컬렉션에서 exchanges_version 확인
        status_ref = db.collection('status').document('batch')
        status_data = status_ref.get().to_dict()
        exchanges_version = status_data.get('exchanges_version', '')
        
        if not exchanges_version:
            logger.warning("⚠️ exchanges_version이 없어 삭제 작업을 건너뜁니다")
            return 0
        
        # exchanges_version으로부터 보관 기간 이전 날짜 계산
        try:
            version_date = datetime.strptime(exchanges_version, '%Y%m%d')
            cutoff_date = version_date - timedelta(days=EXCHANGES_RETENTION_DAYS)
            cutoff_str = cutoff_date.strftime('%Y%m%d')
        except ValueError:
            logger.error(f"❌ exchanges_version 형식 오류: {exchanges_version}")
            return 0
        
        logger.info(f"🗑️ exchanges 컬렉션 정리 시작 (exchanges_version: {exchanges_version}, cutoff: {cutoff_str})")
        
        collection_ref = db.collection('exchanges')
        deleted_count = 0
        batch = db.batch()
        batch_size = 0
        
        for doc in collection_ref.stream():
            doc_data = doc.to_dict()
            doc_timestamp = doc_data.get('timestamp', '')
            
            # exchanges_version으로부터 3일 전보다 이전인 문서 삭제
            if doc_timestamp and doc_timestamp <= cutoff_str:
                batch.delete(doc.reference)
                deleted_count += 1
                batch_size += 1
                
                # 배치 크기 제한에 도달하면 커밋
                if batch_size >= MAX_BATCH_SIZE:
                    batch.commit()
                    logger.info(f"🔄 exchanges 이전 버전 문서 배치 삭제 진행: {deleted_count}개")
                    batch = db.batch()
                    batch_size = 0
        
        # 남은 문서들 커밋
        if batch_size > 0:
            batch.commit()
        
        logger.info(f"✅ exchanges 컬렉션 이전 버전 문서 삭제 완료: {deleted_count}개 (기준: {exchanges_version}, cutoff: {cutoff_str})")
        return deleted_count
        
    except Exception as e:
        logger.error(f"❌ exchanges 컬렉션 이전 버전 문서 삭제 실패: {e}")
        # 개별 문서 삭제로 폴백 시도
        try:
            logger.info(f"🔄 exchanges 개별 문서 삭제로 폴백 시도")
            collection_ref = db.collection('exchanges')
            fallback_deleted = 0
            
            for doc in collection_ref.limit(100).stream():  # 제한된 개수로 시도
                doc_data = doc.to_dict()
                doc_timestamp = doc_data.get('timestamp', '')
                
                if doc_timestamp and doc_timestamp <= cutoff_str:
                    doc.reference.delete()
                    fallback_deleted += 1
            
            logger.info(f"✅ exchanges 폴백 삭제 성공: {fallback_deleted}개")
            return fallback_deleted
            
        except Exception as fallback_error:
            logger.error(f"❌ exchanges 폴백 삭제도 실패: {fallback_error}")
            return 0

# ----------------- 타임아웃 처리 함수 -----------------
def handle_timeout_or_error(run_mode, error=None):
    """타임아웃이나 오류 발생 시 실패한 거래소 정보를 기록하고 status 업데이트"""
    try:
        if run_mode == 'tickers' or run_mode == 'all':
            # 타임아웃으로 인한 실패 정보 기록
            timeout_error_data = {
                'error_type': 'timeout_or_error',
                'error_message': str(error) if error else 'Job timeout or unexpected error',
                'timestamp': kst.strftime("%Y%m%d"),
                'run_mode': run_mode
            }
            
            # failed_exchanges 컬렉션에 타임아웃 정보 저장
            db.collection(failed_collection).document('timeout_error').set(timeout_error_data)
            logger.error(f"❌ 타임아웃/오류로 인한 실패 정보 기록: {timeout_error_data}")
            
            # batch_status에서 new_tickers를 false로 설정 (버전 정보는 변경하지 않음)
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_tickers": False,
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.info("🔄 타임아웃으로 인해 new_tickers를 false로 설정 (버전 정보 보존)")
            
        elif run_mode == 'coins':
            # 타임아웃으로 인한 실패 정보 기록
            timeout_error_data = {
                'error_type': 'timeout_or_error',
                'error_message': str(error) if error else 'Job timeout or unexpected error',
                'timestamp': kst.strftime("%Y%m%d"),
                'run_mode': run_mode
            }
            
            # failed_exchanges 컬렉션에 타임아웃 정보 저장
            db.collection(failed_collection).document('timeout_error').set(timeout_error_data)
            logger.error(f"❌ 타임아웃/오류로 인한 실패 정보 기록: {timeout_error_data}")
            
            # batch_status에서 new_coins를 false로 설정 (버전 정보는 변경하지 않음)
            batch_status_ref = db.collection('status').document('batch')
            batch_status_ref.set({
                "new_coins": False,
                "last_updated": kst.isoformat()
            }, merge=True)
            logger.info("🔄 타임아웃으로 인해 new_coins를 false로 설정 (버전 정보 보존)")
            
    except Exception as status_error:
        logger.error(f"❌ 타임아웃 처리 중 오류 발생: {status_error}")

# ----------------- 메인 실행 -----------------
if __name__ == "__main__":
    try:
        start_time = time.perf_counter()
        run_mode = os.getenv('RUN_MODE', 'all').strip().lower()

        if run_mode == 'tickers':
            logger.info("   CoinGecko API를 통한 거래소 티커/페어 수집 시작 (RUN_MODE=tickers)")
            all_data, completed_exchanges, failed_exchanges = collect_exchange_tickers()
            logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_data)}개 티커/페어")
            logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
            if failed_exchanges:
                logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")

        elif run_mode == 'coins':
            logger.info("   CoinGecko 상위 2000개 코인 수집 시작 (RUN_MODE=coins)")
            processed_count = collect_coingecko_top_coins()
            logger.info(f"✅ CoinGecko 코인 데이터 수집 완료: {processed_count}개 코인")

        elif run_mode == 'cleanup':
            logger.info("   오래된 컬렉션 정리 시작 (RUN_MODE=cleanup)")
            
            # cleanup 작업 시작 시 batch_status 업데이트
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.info("🔄 cleanup 작업 시작")
            except Exception as e:
                logger.error(f"❌ batch_status 초기화 실패: {e}")
            
            # cleanup 작업 실행
            delete_old_collections("completed_exchanges_")
            delete_old_collections("failed_exchanges_")
            delete_old_collections("failed_pings_")
            delete_old_documents_from_collections()
            deleted_exchanges_count = delete_old_exchanges_documents()
            
            # cleanup 작업 성공 시 batch_status 업데이트
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "cleanup_date": kst.strftime("%Y%m%d"),
                    "exchanges_deleted_count": deleted_exchanges_count,  # 삭제된 exchanges 문서 수 추가
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.info(f"✅ batch_status cleanup 완료: {kst.strftime('%Y%m%d')} (exchanges 삭제: {deleted_exchanges_count}개)")
            except Exception as e:
                logger.error(f"❌ batch_status 업데이트 실패: {e}")
            
            logger.info("✅ 오래된 컬렉션 정리 완료")

        elif run_mode == 'delete-exchanges':
            logger.info("🗑️ [임시] exchanges 컬렉션만 삭제 시작 (RUN_MODE=delete-exchanges)")
            
            # 작업 시작 시 batch_status 업데이트
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.info("🔄 exchanges 삭제 작업 시작")
            except Exception as e:
                logger.error(f"❌ batch_status 초기화 실패: {e}")
            
            # exchanges 컬렉션의 모든 문서 즉시 삭제
            logger.info("⚠️ [임시] exchanges 컬렉션의 모든 문서를 즉시 삭제합니다")
            deleted_exchanges_count = delete_all_exchanges_documents()
            logger.info(f"✅ [임시] exchanges 컬렉션 삭제 완료: {deleted_exchanges_count}개 문서")
            
            # 작업 완료 시 batch_status 업데이트
            try:
                batch_status_ref = db.collection('status').document('batch')
                batch_status_ref.set({
                    "exchanges_deleted_date": kst.strftime("%Y%m%d"),
                    "exchanges_deleted_count": deleted_exchanges_count,
                    "last_updated": kst.isoformat()
                }, merge=True)
                logger.info(f"✅ batch_status exchanges 삭제 완료: {kst.strftime('%Y%m%d')} (삭제: {deleted_exchanges_count}개)")
            except Exception as e:
                logger.error(f"❌ batch_status 업데이트 실패: {e}")
            
            logger.info("✅ exchanges 컬렉션 삭제 작업 완료")

        else:
            logger.info("   CoinGecko API를 통한 거래소 티커/페어 수집 시작 (RUN_MODE=all)")
            all_data, completed_exchanges, failed_exchanges = collect_exchange_tickers()
            logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_data)}개 티커/페어")
            logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
            if failed_exchanges:
                logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")

            logger.info("   CoinGecko 상위 2000개 코인 수집 시작")
            processed_count = collect_coingecko_top_coins()
            logger.info(f"✅ CoinGecko 코인 데이터 수집 완료: {processed_count}개 코인")

        end_time = time.perf_counter()
        logger.info(f"✅ 실행 완료 (mode={run_mode})")
        logger.info(f"⏱️ 총 소요시간: {end_time - start_time:.2f}초")
        
    except Exception as e:
        logger.error(f"❌ 실행 중 오류 발생: {e}")
        # 타임아웃이나 오류 발생 시 실패 정보 기록
        handle_timeout_or_error(run_mode, e)
        raise