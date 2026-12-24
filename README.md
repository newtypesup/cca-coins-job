# cca-coins-job

# 코인 데이터 수집 배치

## 1. 프로젝트 소개

CoinGecko API를 활용하여 주요 암호화폐 거래소의 티커 및 거래 페어 정보와 상위 2,000개 코인 정보를 수집하고, Firebase Firestore에 저장하는 Python 기반 데이터 수집 배치 프로그램입니다.

## 2. 주요 기능

- CoinGecko API를 통한 거래소 목록 수집
- 선정된 19개 거래소의 티커 및 거래 페어 수집
- 거래소별 수집 데이터 저장 및 관리
- 시가총액 기준 상위 2,000개 코인 정보 수집
- Firebase Firestore 데이터 저장
- 거래소 API 연결 상태 확인
- 수집 실패 및 오류 정보 기록
- 오래된 데이터 자동 정리
- 작업 상태 및 데이터 버전 관리
- 작업 분할 실행을 위한 샤딩 지원

## 3. 사용 기술

- Python
- CoinGecko API
- Firebase Admin SDK
- Google Cloud Firestore
- Requests

## 4. 데이터베이스 구조

| 컬렉션 | 용도 |
|---|---|
| tickers | 거래소별 티커 및 거래 페어 정보 |
| coins | 상위 2,000개 코인 정보 |
| exchanges | 거래소별 티커 데이터 통합 저장 |
| status | 데이터 수집 상태 및 버전 관리 |
| completed_exchanges_날짜 | 수집 성공 거래소 기록 |
| failed_exchanges_날짜 | 수집 실패 거래소 기록 |
| failed_pings_날짜 | 거래소 연결 확인 실패 기록 |

## 5. 실행 모드

환경변수 `RUN_MODE`를 통해 작업을 구분하여 실행할 수 있습니다.

| 실행 모드 | 기능 |
|---|---|
| all | 전체 데이터 수집 |
| tickers | 거래소 티커 및 페어 수집 |
| coins | 상위 2,000개 코인 수집 |
| cleanup | 오래된 데이터 정리 |
| delete-exchanges | exchanges 컬렉션 전체 삭제 |

※ `delete-exchanges`는 데이터 전체 삭제 기능이므로 실행에 주의해야 합니다.

## 6. 주요 처리 방식

- API 호출 실패 시 재시도 처리
- API 요청 제한을 고려한 호출 간 대기 시간 적용
- 대량 데이터 저장을 위한 Firestore 배치 처리
- Firestore 문서 크기를 고려한 데이터 분할 저장
- 거래소별 수집 성공 및 실패 상태 기록
- 데이터 보관 기간에 따른 오래된 데이터 정리
- 샤딩을 통한 작업 분산 처리 지원

## 7. 환경변수

Firebase 서비스 계정 인증에 다음 환경변수를 사용합니다.

- `FIREBASE_SERVICE_ACCOUNT_JSON`
- `RUN_MODE`
- `SHARD_COUNT`
- `SHARD_INDEX`

서비스 계정 키 파일 경로를 통한 인증도 지원합니다.

`/secrets/SERVICE_ACCOUNT_KEY`

## 8. 참고 사항

거래소 티커 및 코인 데이터의 수집 출처는 CoinGecko API입니다.

수집된 데이터는 Firebase Firestore에 저장되며, 작업 상태와 데이터 버전을 별도로 관리합니다.

<img width="756" height="1509" alt="COALA1" src="https://github.com/user-attachments/assets/6d769c87-e5d3-46a4-b5fd-ba1bcb465939" />

<img width="756" height="1506" alt="COALA3" src="https://github.com/user-attachments/assets/a8e89411-48e8-4163-b7fd-851a71c54f05" />



