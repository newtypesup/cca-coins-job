import requests
import pandas as pd
import time
from datetime import datetime, timedelta, timezone
import logging
import os
import firebase_admin # type: ignore
from firebase_admin import credentials, firestore # type: ignore
import json

kst =  datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=9)))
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
        with open(secret_file, 'r') as f:
            service_account_json = f.read()
    
if service_account_json:
    cred = credentials.Certificate(json.loads(service_account_json))
    firebase_admin.initialize_app(cred)
    db = firestore.client()
else:
    raise ValueError("Firebase 서비스 계정 키를 찾을 수 없습니다. FIREBASE_SERVICE_ACCOUNT_JSON 환경변수 또는 /secrets/SERVICE_ACCOUNT_KEY 파일을 확인해주세요.")

# ----------------- CoinGecko API 설정 -----------------
# CoinGecko API를 사용하여 상위 150개 거래소 처리   
# ----------------- 컬렉션 이름과 날짜 -----------------
today_str = kst.strftime("%Y%m%d")
tickers_collection = "tickers"  # 날짜 제거, 단일 컬렉션 사용
logos_collection = "logos"      # 날짜 제거, 단일 컬렉션 사용
failed_collection = f"failed_exchanges_{today_str}"
completed_collection = f"completed_exchanges_{today_str}"

# ----------------- 이전 컬렉션 삭제 -----------------
def delete_old_collections(prefix):
    # failed_exchanges_ 컬렉션은 7일, 나머지는 3일 전부터 삭제
    if prefix == "failed_exchanges_":
        cutoff_date = kst - timedelta(days=7)  # 일주일 전
    else:
        cutoff_date = kst - timedelta(days=3)  # 3일 전
    cutoff_str = cutoff_date.strftime("%Y%m%d")
    logger.info(f"🗑️ 오래된 컬렉션 정리 시작 (prefix: {prefix}, cutoff: {cutoff_str})")
    
    collections = db.collections()
    deleted_count = 0
    
    for col in collections:
        col_id = col.id
        if col_id.startswith(prefix):
            # tickers, logos 컬렉션은 삭제하지 않음
            if col_id in ['tickers', 'logos']:
                continue
                
            # 날짜 부분 추출 (예: failed_exchanges_20250904 -> 20250904)
            date_part = col_id.split("_")[-1]
            
            # 날짜 형식 검증 (8자리 숫자)
            if len(date_part) == 8 and date_part.isdigit():
                if date_part <= cutoff_str:  # cutoff 날짜보다 이전만 삭제
                    try:
                        # 배치 삭제 방식으로 변경
                        doc_count = 0
                        batch = db.batch()
                        batch_size = 0
                        max_batch_size = 500  # Firestore 배치 제한
                        
                        for doc in col.stream():
                            batch.delete(doc.reference)
                            doc_count += 1
                            batch_size += 1
                            
                            # 배치 크기 제한에 도달하면 커밋
                            if batch_size >= max_batch_size:
                                batch.commit()
                                logger.info(f"🔄 배치 삭제 진행: {col_id} ({doc_count}개 문서)")
                                batch = db.batch()
                                batch_size = 0
                        
                        # 남은 문서들 커밋
                        if batch_size > 0:
                            batch.commit()
                        
                        logger.info(f"🗑️ 오래된 컬렉션 삭제: {col_id} ({doc_count}개 문서)")
                        deleted_count += 1
                    except Exception as e:
                        logger.error(f"❌ 컬렉션 삭제 실패: {col_id} - {e}")
                        # 개별 문서 삭제로 폴백 시도
                        try:
                            logger.info(f"🔄 개별 문서 삭제로 폴백 시도: {col_id}")
                            docs = col.limit(100).stream()  # 제한된 개수로 시도
                            for doc in docs:
                                doc.reference.delete()
                            logger.info(f"✅ 폴백 삭제 성공: {col_id}")
                            deleted_count += 1
                        except Exception as fallback_error:
                            logger.error(f"❌ 폴백 삭제도 실패: {col_id} - {fallback_error}")
                else:
                    logger.info(f"📅 컬렉션 유지: {col_id} (날짜: {date_part})")
            else:
                logger.warning(f"⚠️ 잘못된 날짜 형식: {col_id}")
    
    logger.info(f"✅ 오래된 컬렉션 정리 완료: {deleted_count}개 삭제")

# ----------------- tickers, logos 컬렉션에서 오래된 문서 삭제 -----------------
def delete_old_documents_from_collections():
    """tickers, logos 컬렉션에서 timestamp 필드가 3일 전 이전인 문서들을 삭제"""
    cutoff_date = kst - timedelta(days=3)  # 3일 전
    cutoff_str = cutoff_date.strftime("%Y%m%d")
    logger.info(f"🗑️ tickers, logos 컬렉션에서 오래된 문서 삭제 시작 (cutoff: {cutoff_str})")
    
    collections_to_clean = ['tickers', 'logos']
    total_deleted = 0
    
    for collection_name in collections_to_clean:
        try:
            collection_ref = db.collection(collection_name)
            deleted_count = 0
            batch = db.batch()
            batch_size = 0
            max_batch_size = 500  # Firestore 배치 제한
            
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
                    if batch_size >= max_batch_size:
                        batch.commit()
                        logger.info(f"🔄 {collection_name} 배치 삭제 진행: {deleted_count}개 문서")
                        batch = db.batch()
                        batch_size = 0
            
            # 남은 문서들 커밋
            if batch_size > 0:
                batch.commit()
            
            logger.info(f"🗑️ {collection_name} 컬렉션에서 오래된 문서 삭제: {deleted_count}개")
            total_deleted += deleted_count
            
        except Exception as e:
            logger.error(f"❌ {collection_name} 컬렉션 문서 삭제 실패: {e}")
            # 개별 문서 삭제로 폴백 시도
            try:
                logger.info(f"🔄 {collection_name} 개별 문서 삭제로 폴백 시도")
                collection_ref = db.collection(collection_name)
                fallback_deleted = 0
                
                for doc in collection_ref.limit(100).stream():  # 제한된 개수로 시도
                    doc_data = doc.to_dict()
                    doc_timestamp = doc_data.get('timestamp', '')
                    
                    if doc_timestamp and doc_timestamp < cutoff_str:
                        doc.reference.delete()
                        fallback_deleted += 1
                
                logger.info(f"✅ {collection_name} 폴백 삭제 성공: {fallback_deleted}개")
                total_deleted += fallback_deleted
                
            except Exception as fallback_error:
                logger.error(f"❌ {collection_name} 폴백 삭제도 실패: {fallback_error}")
    
    logger.info(f"✅ tickers, logos 컬렉션 오래된 문서 정리 완료: 총 {total_deleted}개 삭제")


# ----------------- CoinGecko API를 사용한 거래소 티커/페어 수집 -----------------
def collect_exchange_tickers():
    delete_old_collections("completed_exchanges_")  # completed_exchanges_날짜 컬렉션만 삭제
    delete_old_documents_from_collections()  # tickers, logos 컬렉션에서 오래된 문서 삭제
    
    # CoinGecko API를 통해 상위 150개 거래소 리스트 가져오기
    logger.info("🔄 CoinGecko API를 통해 거래소 리스트 수집 중...")
    url = "https://api.coingecko.com/api/v3/exchanges"
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        exchanges = response.json()
        
        # trust_score_rank 기준으로 정렬 (낮은 순위가 상위)
        sorted_exchanges = sorted(exchanges, key=lambda x: x.get('trust_score_rank', 999), reverse=False)
        
        # 상위 150개 거래소만 선택
        top_150_exchanges = sorted_exchanges[:150]
        logger.info(f"✅ 상위 100개 거래소 리스트 수집 완료")
        
    except Exception as e:
        logger.error(f"❌ 거래소 리스트 수집 실패: {e}")
        return [], [], []

    # ----- 샤딩 적용 (기본적으로 모든 거래소 처리) -----
    shard_count = int(os.getenv('SHARD_COUNT', '1'))  # 기본값 1 (모든 거래소 처리)
    shard_index = int(os.getenv('SHARD_INDEX', '0'))
    
    # 샤딩에 따라 처리할 거래소 선택
    shard_exchanges = []
    for i, exchange in enumerate(top_150_exchanges):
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
        
        logger.info(f"🔄 {i+1}번째 거래소 처리 중: {exchange_id} ({exchange_name})")
        
        try:
            # 거래소별 티커/페어 데이터 가져오기
            ticker_url = f"https://api.coingecko.com/api/v3/exchanges/{exchange_id}/tickers"
            response = requests.get(ticker_url)
            response.raise_for_status()
            data = response.json()
            
            tickers = data.get("tickers", [])
            if not tickers:
                logger.warning(f"⚠️ {exchange_id} 티커/페어 없음")
                failed_exchanges.append({
                    'exchange_id': exchange_id,
                    'exchange_name': exchange_name,
                    'trust_score_rank': trust_score_rank,
                    'error': 'No tickers available',
                    'timestamp': kst.strftime("%Y%m%d")
                })
                continue
            
            processed_pairs = 0
            
            for ticker in tickers:
                try:
                    base = ticker.get('base', '').strip().upper()
                    target = ticker.get('target', '').strip().upper()
                    
                    if not base or not target:
                        continue
                    
                    # 문서 ID 생성: {exchange_id}_{base}_{target}
                    doc_id = f"{exchange_id}_{base}_{target}"
                    
                    # 검색용 키워드 생성 (두 번째 문자부터 시작)
                    pair_no_slash = f"{base}{target}"
                    keywords = [pair_no_slash[0:i+1] for i in range(1, len(pair_no_slash))]
                    
                    # Firestore에 저장
                    db.collection(tickers_collection).document(doc_id).set({
                        "exchange_id": exchange_id,
                        "exchange_name": exchange_name,
                        "base": base,
                        "target": target,
                        "keywords": keywords,
                        "timestamp": kst.strftime("%Y%m%d"),
                        "trust_score_rank": trust_score_rank,
                        "source": "coingecko"
                    })
                    
                    all_exchange_data.append({
                        "exchange_id": exchange_id,
                        "exchange_name": exchange_name,
                        "base": base,
                        "target": target,
                        "trust_score_rank": trust_score_rank
                    })
                    processed_pairs += 1
                    
                except Exception as e:
                    logger.warning(f"⚠️ {exchange_id} 티커 처리 오류: {e}")
                    continue
            
            logger.info(f"📊 {exchange_id} 처리 통계: {processed_pairs}개 티커/페어 처리")
            
            completed_exchanges.append({
                'exchange_id': exchange_id,
                'exchange_name': exchange_name,
                'trust_score_rank': trust_score_rank,
                'pairs_count': processed_pairs,
                'timestamp': kst.strftime("%Y%m%d")
            })
            
            # 성공한 거래소 정보 저장
            db.collection(completed_collection).document(exchange_id).set({
                "exchange_id": exchange_id,
                "exchange_name": exchange_name,
                "trust_score_rank": trust_score_rank,
                "method": "coingecko",
                "pairs_count": processed_pairs,
                "timestamp": kst.strftime("%Y%m%d"),
                "status": "success"
            })
            
            logger.info(f"✅ {exchange_id} 처리 완료")
            
        except Exception as e:
            logger.error(f"❌ {exchange_id} 처리 실패: {e}")
            failed_exchanges.append({
                'exchange_id': exchange_id,
                'exchange_name': exchange_name,
                'trust_score_rank': trust_score_rank,
                'error': str(e),
                'timestamp': kst.strftime("%Y%m%d")
            })
            
            # 실패한 거래소 정보 저장
            db.collection(failed_collection).document(exchange_id).set(failed_exchanges[-1])
        
        # rate limit 방지
        time.sleep(10)
    
    logger.info(f"✅ 거래소 데이터 수집 완료: {len(all_exchange_data)}개 티커/페어")
    logger.info(f"✅ 성공한 거래소: {len(completed_exchanges)}개")
    if failed_exchanges:
        logger.warning(f"❌ 실패한 거래소: {len(failed_exchanges)}개")
    
    return all_exchange_data, completed_exchanges, failed_exchanges

# ----------------- logos 컬렉션에서 기존 문서 삭제 -----------------
def delete_existing_logos():
    """logos 컬렉션에서 기존 문서들을 모두 삭제"""
    logger.info("🗑️ logos 컬렉션에서 기존 문서 삭제 시작")
    
    try:
        collection_ref = db.collection(logos_collection)
        deleted_count = 0
        batch = db.batch()
        batch_size = 0
        max_batch_size = 500  # Firestore 배치 제한
        
        # 컬렉션의 모든 문서를 스트림으로 가져와서 삭제
        for doc in collection_ref.stream():
            batch.delete(doc.reference)
            deleted_count += 1
            batch_size += 1
            
            # 배치 크기 제한에 도달하면 커밋
            if batch_size >= max_batch_size:
                batch.commit()
                logger.info(f"🔄 logos 배치 삭제 진행: {deleted_count}개 문서")
                batch = db.batch()
                batch_size = 0
        
        # 남은 문서들 커밋
        if batch_size > 0:
            batch.commit()
        
        logger.info(f"✅ logos 컬렉션에서 기존 문서 삭제 완료: {deleted_count}개")
        return deleted_count
        
    except Exception as e:
        logger.error(f"❌ logos 컬렉션 문서 삭제 실패: {e}")
        # 개별 문서 삭제로 폴백 시도
        try:
            logger.info(f"🔄 logos 개별 문서 삭제로 폴백 시도")
            collection_ref = db.collection(logos_collection)
            fallback_deleted = 0
            
            for doc in collection_ref.limit(100).stream():  # 제한된 개수로 시도
                doc.reference.delete()
                fallback_deleted += 1
            
            logger.info(f"✅ logos 폴백 삭제 성공: {fallback_deleted}개")
            return fallback_deleted
            
        except Exception as fallback_error:
            logger.error(f"❌ logos 폴백 삭제도 실패: {fallback_error}")
            return 0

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
    # logos 컬렉션에서 기존 문서들을 모두 삭제
    delete_existing_logos()
    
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
            db.collection(logos_collection).document(str(market_cap_rank)).set({
                "ticker": ticker,
                "full_name": full_name,
                "logo_url": logo_url,
                "market_cap_rank": market_cap_rank,
                "timestamp": kst.strftime("%Y%m%d")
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
            logger.info("   CoinGecko API를 통한 거래소 티커/페어 수집 시작 (RUN_MODE=tickers)")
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
            delete_old_collections("completed_exchanges_")  # completed_exchanges_날짜 컬렉션만 삭제
            delete_old_documents_from_collections()  # tickers, logos 컬렉션에서 오래된 문서 삭제
            logger.info("✅ 오래된 컬렉션 정리 완료")


        else:
            logger.info("   CoinGecko API를 통한 거래소 티커/페어 수집 시작 (RUN_MODE=all)")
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