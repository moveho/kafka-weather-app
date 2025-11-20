# Kafka + Faust 실시간 온도 데이터 처리 프로젝트

이 프로젝트는 **Apache Kafka**와 **Faust** (Python Stream Processing Library)를 사용하여 실시간 데이터 파이프라인을 구축하는 예제입니다.
가상의 온도 센서 데이터를 생성하고, 이를 실시간으로 분석하여 평균 온도 계산 및 급격한 온도 변화를 감지합니다.

## 🚀 주요 기능

1.  **실시간 데이터 생성 (Producer)**: 0.5초마다 가상의 온도 데이터를 생성하여 Kafka로 전송합니다.
2.  **실시간 스트림 처리 (Processor)**:
    *   **실시간 평균 계산**: 들어오는 모든 데이터의 누적 평균을 계산합니다 (Stateful Processing).
    *   **윈도우 집계**: 10초 단위로 데이터를 묶어서 통계를 냅니다 (Windowing).
    *   **이상 감지**: 이전 온도와 현재 온도의 차이가 5도 이상일 경우 경고를 발생시킵니다.

## 🎨 아키텍처 시각화 (Architecture Deep Dive)

이 프로젝트의 데이터 흐름과 내부 동작 원리를 시각적으로 학습할 수 있는 인터랙티브 페이지를 제공합니다. Producer에서 Kafka를 거쳐 Faust Processor가 상태(State)를 업데이트하는 과정을 애니메이션으로 확인해보세요.

👉 **[아키텍처 시뮬레이션 보기](./docs/index.html)** (GitHub Pages 배포 시 웹에서 바로 확인 가능)

## 🛠️ 필수 조건 (Prerequisites)

*   **Docker & Docker Compose**: Kafka와 Zookeeper 실행을 위해 필요합니다.
*   **Python 3.8 이상**: 코드 실행을 위해 필요합니다.
*   **WSL 2 (Windows 사용자)**: Windows 환경에서는 WSL(Ubuntu 등) 위에서 실행하는 것을 권장합니다.

## 📦 설치 및 설정 (Installation)

### 1. 프로젝트 클론
```bash
git clone <repository-url>
cd kafka-weather-project
```

### 2. 인프라 실행 (Kafka & Zookeeper)
Docker Compose를 사용하여 Kafka 브로커와 Zookeeper를 실행합니다.
```bash
docker-compose up -d
```

### 3. Python 가상환경 설정
**주의 (Windows/WSL 사용자):** Windows에서 생성한 가상환경 폴더는 WSL에서 작동하지 않을 수 있습니다. WSL 터미널에서 아래 명령어로 가상환경을 설정해주세요.

```bash
# 가상환경 생성
python3 -m venv venv

# 가상환경 활성화
source venv/bin/activate

# 라이브러리 설치
pip install -r requirements.txt
```

## ▶️ 실행 방법 (Usage)

두 개의 터미널 창이 필요합니다. (모두 프로젝트 폴더 경로에서 실행)

### 터미널 1: 데이터 생성기 (Producer) 실행
온도 데이터를 생성하여 Kafka의 `weather-readings` 토픽으로 계속 보냅니다.
```bash
source venv/bin/activate
python producer.py
```
*실행 결과: `Sent: {'sensor_id': 'sensor-1', ...}` 로그가 계속 출력됩니다.*

### 터미널 2: 데이터 처리기 (Processor) 실행
Kafka에서 데이터를 받아 실시간으로 분석합니다.
```bash
source venv/bin/activate
faust -A processor worker -l info
```
*실행 결과: 초기 연결 로그 후, `Received: 25.50°C | Running Avg: ...` 로그가 출력됩니다.*

## 🔍 동작 원리 (Architecture)

1.  **Producer (`producer.py`)**:
    *   랜덤한 온도 값(20~30도)을 생성합니다.
    *   JSON 형식으로 직렬화하여 Kafka의 `weather-readings` 토픽으로 전송합니다.

2.  **Kafka (`docker-compose.yml`)**:
    *   데이터의 중계소 역할을 합니다. Producer가 보낸 메시지를 안전하게 저장하고 Consumer에게 전달합니다.

3.  **Processor (`processor.py`)**:
    *   **Faust** 라이브러리를 사용하여 Kafka 토픽을 구독(Subscribe)합니다.
    *   **Table (State Store)**: `stats_table`이라는 메모리 내 저장소를 사용하여 지금까지의 합계와 개수를 기억합니다. 이를 통해 매번 전체 데이터를 다시 계산하지 않고도 실시간 평균을 구할 수 있습니다.
    *   **Logic**:
        *   새로운 데이터 도착 -> 이전 값과 비교 (급격한 변동 체크) -> Table 업데이트 -> 평균 계산 -> 로그 출력

## 📂 프로젝트 구조

```
kafka-weather-project/
├── docker-compose.yml   # Kafka, Zookeeper 실행 설정
├── producer.py          # 온도 데이터 생성 스크립트
├── processor.py         # Faust 스트림 처리 애플리케이션
├── requirements.txt     # 필요한 Python 라이브러리 목록
└── README.md            # 프로젝트 설명서
```

## ⚠️ 트러블슈팅

*   **`GroupCoordinatorNotAvailableError`**: Processor를 처음 실행할 때 자주 보이는 로그입니다. Kafka와 연결을 맺는 과정이니 잠시 기다리면 `Joined group...` 메시지와 함께 정상 작동합니다.
*   **`ModuleNotFoundError`**: `source venv/bin/activate`를 했는지 확인해주세요.
