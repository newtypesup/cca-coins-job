"""
거래소 API URL 생성 모듈
GCP 환경에서도 재사용 가능하도록 모듈화
"""
import time
from typing import Optional


def get_exchange_api_url(exchange_id: str, base: str, target: str) -> Optional[str]:
    """거래소별 API URL 생성 (모듈화)"""
    base_upper = base.upper()
    target_upper = target.upper()
    base_lower = base.lower()
    target_lower = target.lower()
    
    # timestamp가 필요한 거래소를 위한 현재 시간 계산
    current_timestamp = int(time.time())
    since_timestamp = current_timestamp - 600  # 10분 전 (kraken용)
    
    url_map = {
        'binance': f'https://api.binance.com/api/v3/klines?symbol={base_upper}{target_upper}&interval=1m&limit=10',
        'bybit': f'https://api.bybit.com/v5/market/kline?category=spot&symbol={base_upper}{target_upper}&interval=1&limit=10',
        'bybit_spot': f'https://api.bybit.com/v5/market/kline?category=spot&symbol={base_upper}{target_upper}&interval=1&limit=10',
        'okex': f'https://www.okx.com/api/v5/market/candles?instId={base_upper}-{target_upper}&bar=1m&limit=10',
        'gate': f'https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={base_upper}_{target_upper}&interval=1m&limit=10',
        'mxc': f'https://api.mexc.com/api/v3/klines?symbol={base_upper}{target_upper}&interval=1m&limit=10',
        'gdax': f'https://api.exchange.coinbase.com/products/{base_upper}-{target_upper}/candles?granularity=60',
        'crypto_com': f'https://api.crypto.com/v2/public/get-candlestick?instrument_name={base_upper}_{target_upper}&timeframe=1m&limit=10',
        'huobi': f'https://api.huobi.com/market/history/kline?symbol={base_lower}{target_lower}&period=1min&size=10',
        'bingx': f'https://open-api.bingx.com/openApi/spot/v1/market/kline?symbol={base_upper}-{target_upper}&interval=1m&limit=10',
        'bitmart': f'https://api-cloud.bitmart.com/spot/quotation/v3/lite-klines?symbol={base_upper}_{target_upper}&step=1&limit=10',
        'bitget': f'https://api.bitget.com/api/v2/spot/market/candles?symbol={base_upper}{target_upper}&granularity=1min&limit=10',
        'kraken': f'https://api.kraken.com/0/public/OHLC?pair={base_upper}{target_upper}&interval=1&since={since_timestamp}',
        'kucoin': f'https://api.kucoin.com/api/v1/market/candles?symbol={base_upper}-{target_upper}&type=1min&limit=10',
        'bitstamp': f'https://www.bitstamp.net/api/v2/ohlc/{base_lower}{target_lower}/?step=60&limit=10',
        'upbit': f'https://api.upbit.com/v1/candles/minutes/1?market={target_upper}-{base_upper}&count=10',
        'digifinex': f'https://openapi.digifinex.com/v3/kline?symbol={base_lower}_{target_lower}&period=1&limit=10',
        'poloniex': f'https://api.poloniex.com/markets/{base_upper}_{target_upper}/candles?interval=MINUTE_1&limit=10',
        'gemini': f'https://api.gemini.com/v2/candles/{base_lower}{target_lower}/1m?limit=10',
        'lbank': f'https://api.lbkex.com/v2/kline.do?symbol={base_lower}_{target_lower}&size=10&type=minute1&time={int(time.time() * 1000)}',
        'bithumb': f'https://api.bithumb.com/public/candlestick/{base_upper}_{target_upper}/1m?count=10',
    }
    
    return url_map.get(exchange_id)

