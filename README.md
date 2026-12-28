# rust-indexer

[![CI](https://github.com/kyunghoon02/rust-indexer/actions/workflows/ci.yml/badge.svg)](https://github.com/kyunghoon02/rust-indexer/actions/workflows/ci.yml)

이더리움 JSON-RPC로 컨트랙트 이벤트를 받아 PostgreSQL이나 ClickHouse에 저장하는 Rust 인덱서다. 저장할 이벤트는 YAML에 적는다. 프로세스가 중간에 죽거나 reorg가 나도 DB가 체인과 어긋나지 않게 만들었다. RPC 응답에서 누락된 로그도 찾아서 복구하며, 어디까지 찾아내는지는 [검증 수준](#로그-누락)에 따라 다르다.

## 장애 실험

인스턴스 3개로 메인넷의 USDC `Transfer`를 받으면서 하나씩 종료해 봤다.

| 상황 | 횟수 | 결과 |
|---|---:|---|
| 최신 블록을 맡은 인스턴스를 정상 종료 (`docker stop`) | 10 | 0.1~3.1초 뒤 다른 인스턴스가 이어받음 (중앙값 0.7초) |
| 최신 블록을 맡은 인스턴스를 강제 종료 (`docker kill`) | 10 | 7.8~13.2초 뒤 다른 인스턴스가 이어받음 (중앙값 10.7초) |
| 과거 블록을 받던 인스턴스를 강제 종료한 뒤 재시작 | 3 | 남은 블록을 이어서 받음 |

정상 종료할 때는 맡은 작업을 반납하므로, 5초마다 확인하는 대기 인스턴스가 바로 가져간다. 강제 종료되면 반납하지 못해 만료 시간(`lease_seconds`, 실험에서는 10초)이 지나야 넘어간다.

실험이 끝난 뒤 finalized된 7,720개 블록의 452,500행을 다른 RPC에서 받은 로그와 비교했고, 누락되거나 중복되거나 값이 다른 행은 없었다.

2026년 12월에 개발 PC 한 대에서 Docker로 측정했고, 세 인스턴스가 공개 RPC 하나를 같이 썼다. [모니터링](#모니터링)에 있는 명령으로 같은 구성을 띄울 수 있다.

![최신 블록을 맡은 인스턴스를 강제 종료했을 때의 Grafana 대시보드](docs/takeover.png)

같은 구성을 한 번 더 띄워 찍은 화면이다. 왼쪽 아래 "인스턴스별 작업"을 보면, 최신 블록을 맡은 172.22.0.5를 강제 종료하자 대기하던 172.22.0.7이 이어받는다. 다시 띄운 172.22.0.5는 대기한다.

## 실행 방법

Rust 1.94.1 이상과 Docker가 필요하다.

```powershell
docker compose up -d --wait
$env:DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/indexer"
$env:ETH_RPC_URL = "https://..."
cargo run --release -- run --config indexer.example.yaml
```

예제 설정은 오래된 블록을 읽으므로, 과거 블록의 로그를 제공하는 RPC가 필요하다.

`end_block`을 지우면 최신 블록을 계속 따라간다. `Ctrl+C`로 종료한 뒤 다시 실행하면 이어서 진행한다. 로그를 더 보려면 `RUST_LOG=debug`로 실행한다.

## 이벤트 설정

```yaml
processor:
  type: evm_events
  events:
    - table: usdc_transfers
      contract: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"
      event: Transfer(address indexed from_address, address indexed to_address, uint256 amount)
```

이벤트마다 테이블이 하나씩 만들어지고, 파라미터가 컬럼이 된다. `contract`에 주소를 여러 개 적으면 그 컨트랙트들의 이벤트가 한 테이블에 저장된다. 어느 컨트랙트에서 나온 로그인지는 `contract_address` 컬럼에 남는다.

파라미터 이름은 바꿔도 되지만 타입과 `indexed`는 컨트랙트와 같아야 한다. `sqrtPriceX96` 같은 이름은 `sqrt_price_x96`으로 바뀐다.

| Solidity | PostgreSQL |
|---|---|
| `address`, `bytes`, `bytes32` 등 | `bytea` |
| `uint8`~`uint56`, `int8`~`int64` | `bigint` |
| 더 큰 정수 | `numeric` |
| `bool` | `boolean` |
| `string` | `text` |
| 배열, 튜플 | `jsonb` (숫자는 문자열로 저장) |

컨트랙트의 `name`, `symbol`, `decimals`는 `_indexer_contracts` 테이블에 저장한다. 시작할 때 최신 블록에서 읽고, 값이 없거나 읽지 못하면 `NULL`로 두었다가 다음에 시작할 때 다시 읽는다. 읽지 못해도 이벤트는 그대로 저장한다.

`string`, `bytes`, 배열, 튜플에 `indexed`가 붙으면 체인에 해시만 남는다. 이 경우 `이름_hash` 컬럼에 해시를 저장한다.

받은 로그의 형식이 설정에 적은 이벤트와 맞지 않으면, 건너뛰지 않고 에러를 내며 종료한다. ERC-721 컨트랙트에 ERC-20 `Transfer`를 적은 경우가 그렇다. 타입을 잘못 적으면 아예 다른 이벤트로 취급돼 아무것도 저장되지 않으므로, 시작할 때 출력되는 `topic0`을 확인하는 게 좋다.

## DB 선택

기본은 PostgreSQL이다. ClickHouse를 쓰려면 `sink`를 바꾼다.

```yaml
sink:
  type: clickhouse
  url: ${CLICKHOUSE_URL}   # http://user:password@host:8123/database
```

| | PostgreSQL | ClickHouse |
|---|---|---|
| 저장하는 블록 | 최신 블록까지 | finalized 블록만 |
| 여러 인스턴스 | 가능 | 불가능 |
| 중복 없이 조회하려면 | 그대로 조회 | `FINAL`을 붙여서 조회 |
| 컨트랙트의 이름, 심볼, 소수 자릿수 | 저장 | 저장하지 않음 |

ClickHouse에는 여러 테이블을 묶는 트랜잭션이 없다. 그래서 데이터를 먼저 저장하고 블록 번호를 나중에 저장한다. 그 사이에 죽으면 같은 데이터를 한 번 더 저장하고, `ReplacingMergeTree`가 중복을 제거한다. 제거되기 전에도 정확한 결과를 보려면 `SELECT ... FROM usdc_transfers FINAL`처럼 조회한다.

finalized되지 않은 블록은 다시 받았을 때 내용이 달라질 수 있어 ClickHouse에 저장하지 않는다. `finality`가 `finalized`가 아니면 시작할 때 에러를 낸다.

`address`나 `bytes32`는 원본 바이트 그대로 `String`에 저장한다. 읽을 때는 `hex(from_address)`, 조건을 걸 때는 `from_address = unhex('...')`를 쓴다.

## 구조

```mermaid
flowchart LR
    rpc["RPC 노드"]
    subgraph indexer["인덱서"]
        a["인스턴스 1"]
        b["인스턴스 2"]
    end
    db[("PostgreSQL")]
    app["백엔드, 분석 도구 등"]

    a -- "JSON-RPC" --> rpc
    b --> rpc
    a -- "이벤트, 진행 상황" --> db
    b --> db
    app -- "SQL" --> db
```

인스턴스끼리는 직접 통신하지 않는다. 누가 어느 블록을 맡았는지도 PostgreSQL에 저장한다.

### 크레이트

```
crates/
  core       인덱싱 엔진 (체인, DB와 무관)
  evm        JSON-RPC 수집, 이벤트 디코딩
  postgres   PostgreSQL 저장, 작업 분배
  clickhouse ClickHouse 저장
  cli        YAML 설정, 실행 파일
  bench      벤치마크
  dashboard  저장한 이벤트를 보여 주는 웹 화면
k8s/
  base       인덱서 Deployment와 설정
  local      로컬 클러스터용 DB, 모니터링, 웹 대시보드
```

여러 블록 범위를 동시에 받아온 뒤 순서를 맞추고, parent hash가 이어지는지 확인한 다음 저장한다. finalized 블록은 묶어서 커밋하고, 아직 바뀔 수 있는 블록은 하나씩 커밋한다.

### 컴포넌트

```mermaid
flowchart TB
    cli["cli"]
    engine["Engine"]
    source["EvmSource"]
    events["EvmEvents"]
    chsink["ClickhouseSink"]
    sink["PostgresSink"]
    shared["SharedPostgres"]
    rpc["RPC 노드"]
    db[("PostgreSQL")]
    ch[("ClickHouse")]

    cli --> engine
    engine -- "Source" --> source
    engine -- "Processor" --> events
    engine -- "Sink" --> chsink
    engine -- "Sink" --> sink
    engine -- "Coordinator" --> shared
    shared --> sink
    source --> rpc
    shared --> db
    sink --> db
    chsink --> ch
```

화살표에 적힌 `Source`, `Processor`, `Sink`, `Coordinator`는 `core`에 정의한 트레이트다. `Engine`은 이 트레이트만 사용하므로, 다른 체인이나 DB를 지원할 때는 해당 트레이트를 새로 구현하면 된다. `SharedPostgres`는 `cluster`를 설정했을 때만 쓴다.

## 여러 인스턴스로 실행

설정에 `cluster`를 추가하고, 같은 설정 파일로 원하는 만큼 실행하면 된다. 작업 분배도 PostgreSQL로 하므로 따로 띄울 서버는 없다.

```yaml
cluster:
  segment_size: 50000   # 한 인스턴스가 한 번에 맡는 블록 수
  lease_seconds: 30     # 이 시간 동안 응답이 없으면 다른 인스턴스가 이어받음
```

finalized 블록은 구간으로 나눠서 동시에 처리한다. 앞 구간이 모두 끝나면 parent hash가 이어지는지 확인하고, 전체 진행 상황을 그 구간 끝으로 옮긴다. 남은 블록이 `segment_size`보다 적으면 한 인스턴스만 최신 블록을 따라가고, 나머지는 대기한다.

인스턴스가 죽으면 다른 인스턴스가 마지막 커밋 다음부터 이어받는다. 작업을 배정할 때마다 새 토큰을 발급하고 커밋할 때 이 토큰을 확인하므로, 죽은 줄 알았던 인스턴스가 뒤늦게 돌아와도 중복 저장되지 않는다.

```mermaid
sequenceDiagram
    participant A as 인스턴스 A
    participant DB as PostgreSQL
    participant B as 인스턴스 B

    A->>DB: 작업 요청
    DB-->>A: 블록 1~1000, 토큰 a
    A->>DB: 1~400 커밋 (토큰 a)
    Note over A: 멈춤
    Note over DB: lease 만료
    B->>DB: 작업 요청
    DB-->>B: 블록 1~1000, 토큰 b
    B->>DB: 진행 상황 조회
    DB-->>B: 400까지 저장됨
    B->>DB: 401~800 커밋 (토큰 b)
    Note over A: 재개
    A->>DB: 401~800 커밋 (토큰 a)
    DB-->>A: 거부 (토큰 불일치)
    B->>DB: 801~1000 커밋 (토큰 b)
```

RPC 요청 한도가 병목이면 인스턴스마다 다른 RPC를 써야 빨라진다. 같은 RPC를 쓰면 한도를 나눠 쓸 뿐이다. 인스턴스 3개가 공개 RPC 하나를 같이 썼을 때는 과거 블록을 받는 동안 요청의 절반 정도가 한도에 걸렸다.

과거 블록을 나눠 받는 동안에는 테이블에 아직 비어 있는 구간이 있을 수 있다. 빠짐없이 저장된 마지막 블록은 `_indexer_streams`의 `block_number`에서 확인할 수 있다.

## 모니터링

설정에 `metrics`를 추가하면 Prometheus 지표를 `/metrics`로 내보낸다.

```yaml
metrics:
  listen: 127.0.0.1:9100
```

| 지표 | 내용 |
|---|---|
| `indexer_head_block`, `indexer_committed_block` | 최신 블록과 저장한 블록 |
| `indexer_blocks_total`, `indexer_records_total` | 저장한 블록과 행 수 |
| `indexer_rpc_requests_total`, `indexer_rpc_seconds` | RPC 요청 결과와 응답 시간 |
| `indexer_commit_seconds` | 커밋 시간 |
| `indexer_reorgs_total` | 롤백한 횟수 |
| `indexer_recovered_logs_total` | 영수증에서 복구한 로그 수 |
| `indexer_task` | 인스턴스가 맡은 작업 (`backfill`, `follow`, `idle`) |

인덱서 3개와 PostgreSQL, Prometheus, Grafana는 다음 명령으로 한 번에 띄운다.

```powershell
$env:ETH_RPC_URL = "https://..."
docker compose --profile app up -d --build --scale indexer=3
```

대시보드는 http://localhost:3000/d/indexer 에서 볼 수 있다. `docker kill rust-indexer-indexer-1`로 하나를 죽이면 10초쯤 뒤에 다른 인스턴스가 이어받는다. 저장할 이벤트는 `docker/indexer.yaml`에서 바꾼다.

## 웹 대시보드

저장한 이벤트를 보여 주는 화면이다. 위 명령을 실행하면 같이 뜨고, http://localhost:8080 에서 볼 수 있다. PostgreSQL에 저장할 때만 쓸 수 있다.

![USDC 전송의 블록 구간별 전송량과 이벤트 수, 금액이 큰 전송을 보여 주는 웹 대시보드](docs/dashboard.png)

인덱서가 만든 테이블을 DB에서 찾으므로 이벤트를 바꿔도 화면은 고칠 필요가 없다. 어떤 이벤트든 블록 구간별 개수와 최근 이벤트가 나온다. ERC-20 토큰 하나의 전송이라면 전송량, 금액이 큰 전송, 많이 보내고 받은 주소도 나온다. 토큰 여러 개를 한 테이블에 모으면 단위가 달라 합산할 수 없으므로, 이때는 일반 이벤트로 보여 준다. 행을 펼치면 줄여서 보여 준 주소와 큰 숫자를 전부 볼 수 있다.

빠짐없이 저장된 블록까지만 집계한다. 조회하는 동안 새 블록이 저장돼도 숫자끼리 어긋나지 않도록, 한 화면의 값은 모두 같은 시점의 데이터에서 읽는다.

블록이 많을수록 조회가 오래 걸려서 결과를 잠시 재사용한다. 6시간(1,800블록)은 약 20초, 24시간(7,200블록)은 약 1분 30초, 7일(50,400블록)은 약 10분 동안 같은 값이 나온다. 30일 치 USDC 전송에 해당하는 1,296만 행을 만들어 재 보니 24시간은 약 2초, 7일은 약 9초 걸렸다.

DB에는 읽기만 할 수 있는 `dashboard` 계정으로 접속한다. 이 계정은 DB를 처음 만들 때 생긴다. 전에 만든 DB를 계속 쓴다면 아래처럼 한 번 직접 만들어야 한다. 저장할 이벤트를 DB를 만들 때와 다르게 적으면 인덱서가 실행되지 않으므로([한계](#한계)), 이벤트 설정은 그때 쓰던 것을 유지한다.

```powershell
Get-Content docker/postgres/dashboard.sql | docker compose exec -T postgres psql -U indexer
```

## Kubernetes

[kind](https://kind.sigs.k8s.io)로 만든 로컬 클러스터에 인덱서 3개와 PostgreSQL, 웹 대시보드, Prometheus, Grafana를 띄운다.

```powershell
kind create cluster --name rust-indexer
docker build -t rust-indexer:local .
kind load docker-image rust-indexer:local --name rust-indexer
"ETH_RPC_URL=https://..." | Set-Content -Encoding ascii k8s/local/secret.env
kubectl apply -k k8s/local
kubectl -n indexer port-forward svc/grafana 3000:3000
```

Grafana 주소는 위와 같고, 인스턴스가 Pod 이름으로 표시된다. 웹 대시보드는 `kubectl -n indexer port-forward svc/dashboard 8080:8080`을 실행하면 http://localhost:8080 에서 볼 수 있다. 다 쓴 뒤에는 `kind delete cluster --name rust-indexer`로 지운다.

`k8s/base`에는 인덱서만 있다. 다른 클러스터에 배포할 때는 `k8s/base`를 가져다 이미지 주소를 바꾸고, `DATABASE_URL`과 `ETH_RPC_URL`이 든 `indexer` Secret을 만든다. 저장할 이벤트는 `k8s/base/indexer.yaml`에서 바꾼다.

- Pod를 정상 종료하면 맡은 작업을 바로 반납한다. 강제 종료되면 `lease_seconds`가 지난 뒤 다른 Pod가 이어받는다.
- 인덱서는 요청을 받는 서버가 아니라서 readiness probe가 없다. 대신 새 Pod가 10초 동안 떠 있어야 다음 Pod를 교체한다. 설정이 잘못돼서 새 Pod가 바로 죽으면 기존 Pod는 그대로 남는다.
- `replicas`를 늘리는 것은 과거 블록을 받을 때만 효과가 있다. 최신 블록은 Pod 하나만 처리하고 나머지는 대기한다.

## 장애 처리

### 비정상 종료

PostgreSQL에서는 데이터와 마지막으로 처리한 블록 번호를 같은 트랜잭션에 저장한다. 둘 중 하나만 저장되는 경우가 없어서 언제 죽어도 다시 실행하면 이어진다.

`cluster` 없이 같은 인덱서를 실수로 두 개 띄우면, 늦게 커밋한 쪽이 에러를 내고 종료된다. 커밋할 때마다 DB의 진행 상황이 자신이 알던 값과 같은지 확인하기 때문이다.

### Reorg

새 블록의 parent hash가 저장해 둔 블록과 다르면, 공통 조상까지 롤백하고 다시 받는다.

finalized 블록이 바뀐 경우는 대개 RPC 문제이므로, 롤백하지 않고 에러를 내고 종료한다.

### RPC 장애

RPC가 응답하지 않거나 오류를 돌려주면 0.5초부터 30초까지 간격을 늘리며 다시 요청하고, 복구되면 이어서 진행한다. 다시 요청해도 소용없을 때만 종료한다. 체인 ID가 다를 때, 인증에 실패했을 때, RPC에 그 메서드가 없을 때다. 시작할 때 RPC에 연결하지 못해도 종료한다.

### 로그 누락

RPC가 에러 없이 일부 로그를 빼고 응답하는 경우가 있다. 응답을 블록 헤더와 비교해서 누락이 있으면 영수증(`eth_getBlockReceipts`)에서 다시 읽는다. 검증 수준은 `verify`로 정한다.

| `verify` | 검증 방법 |
|---|---|
| `none` | 검증하지 않음 |
| `bloom` (기본값) | 헤더의 `logsBloom`과 비교. 블록의 로그가 전부 누락된 경우를 찾음 |
| `receipts` | 블록마다 영수증을 전부 받아 `receiptsRoot`와 비교. 일부 누락도 찾지만 느림 |

## 성능

공개 RPC는 한 번에 조회할 수 있는 블록 수가 저마다 다르다. drpc 무료 플랜은 100개, 1rpc는 50개였고(2026년 12월) 에러 메시지도 제각각이었다. 그래서 메시지에서 한도를 읽어 내는 대신, 요청이 성공하면 범위를 늘리고 실패하면 줄인다. 헤더 배치 크기도 같은 방식으로 정한다.

아래는 응답에 50ms가 걸리는 mock 노드와 실제 PostgreSQL로 측정한 결과다. "개선 전"은 조회 범위를 고정하고, 헤더를 하나씩 요청하고, `INSERT`로 저장하던 버전이다.

| | 개선 전 | 개선 후 |
|---|---:|---:|
| 로그가 많은 컨트랙트 (블록당 100개), `bloom` | 119 블록/초 | 1,027 블록/초 |
| 로그가 많은 컨트랙트, `none` | 982 블록/초 | 1,111 블록/초 |
| 로그가 드문 컨트랙트 (10블록당 1개), `bloom` | 126 블록/초 | 2,923 블록/초 |
| 로그가 드문 컨트랙트, `none` | 4,040 블록/초 | 32,033 블록/초 |
| 로그가 드문 컨트랙트, `bloom`, 범위 100 / 배치 3 제한 | 125 블록/초 | 266 블록/초 |
| DB 저장만, 1만 행씩 | 138,000 행/초 | 189,000 행/초 |
| DB 저장만, 1행씩 | 218 커밋/초 | 267 커밋/초 |

인스턴스를 늘렸을 때의 결과는 다음과 같다. 블록당 로그가 100개이고 `bloom`을 쓴다. mock 노드는 인스턴스마다 하나씩 두고, PostgreSQL은 하나를 같이 쓴다.

| 인스턴스 | 처리량 |
|---:|---:|
| 1 | 960 블록/초 |
| 2 | 1,588 블록/초 |
| 4 | 2,292 블록/초 |

모두 개발 PC 한 대에서 측정했다. 1만 행씩 저장하는 항목은 실행할 때마다 20% 넘게 차이가 난다.

```powershell
$env:DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/indexer"
cargo run --release -p indexer-bench
```

### 최신 블록을 따라갈 때의 RPC 요청

인스턴스 3개로 메인넷을 5분씩 따라가며 보낸 요청 수다. 5분 동안 나온 블록은 두 번 모두 25개였다.

| | 개선 전 | 개선 후 |
|---|---:|---:|
| 최신 블록을 맡은 인스턴스 | 259 | 134 |
| 대기하는 인스턴스 2개 | 228 | 0 |
| 합계 | 487 | 134 |

개선 전에는 대기하는 인스턴스도 할 일이 있는지 보려고 5초마다 RPC를 호출했다. 지금은 다른 인스턴스가 최신 블록을 맡고 있는지 DB에서만 확인한다. 최신 블록을 맡은 인스턴스는 최신 블록을 읽을 때 얻은 해시로 reorg를 확인하고, 몇 분에 한 번 바뀌는 finalized 블록은 1분마다 읽는다.

## 한계

- 이미 만든 인덱서에는 이벤트를 추가하거나 뺄 수 없다. `name`과 테이블 이름을 새로 정해서 처음부터 받아야 한다.
- 팩토리가 새로 배포하는 컨트랙트는 자동으로 추가되지 않는다. 주소를 직접 적어야 한다.
- `anonymous` 이벤트는 지원하지 않는다.
- `bloom`은 한 블록에서 로그가 일부만 누락되면 찾지 못한다. `receipts`를 써야 한다.
- 블록 헤더는 검증하지 않고 RPC를 믿는다.
- 영수증 형식이 이더리움과 다른 일부 L2에서는 `none`만 쓸 수 있다.
- DB에 커밋하는 동안에는 다음 블록을 요청하지 않는다. 로그가 많은 컨트랙트에서는 이 부분이 병목이고, 인스턴스를 늘리면 줄어든다.
- 최신 블록은 인스턴스가 여러 개여도 하나만 처리한다.
- 저장소에 있는 Docker Compose와 Kubernetes 설정에서는 모든 인스턴스가 같은 RPC를 쓴다. 인스턴스마다 다른 RPC를 쓰려면 `ETH_RPC_URL`을 따로 넣도록 설정을 나눠야 한다.

## 테스트

```powershell
cargo test --workspace
```

DB가 필요한 테스트와 Anvil에서 실제 reorg를 일으키는 테스트는 기본 실행에서 제외된다. 다음과 같이 함께 실행한다.

```powershell
docker compose --profile test up -d --wait
$env:TEST_DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/postgres"
$env:TEST_CLICKHOUSE_URL = "http://indexer:indexer@127.0.0.1:8124/indexer"
$env:TEST_ANVIL_URL = "http://127.0.0.1:8546"
cargo test --workspace -- --include-ignored
```

`crates/core/tests/engine.rs`에는 메모리에 만든 가짜 체인과 DB로 reorg, 비정상 종료, 요청 실패를 무작위로 섞은 시나리오 1,000개를 돌리는 테스트가 있다. 실패하면 출력된 시드로 재현할 수 있다. `crates/postgres/tests/shared.rs`는 실제 PostgreSQL에서 인스턴스 4개를 무작위로 중단시키면서 reorg를 일으키고, 최종 결과가 체인과 같은지 확인한다. `crates/clickhouse/tests/clickhouse.rs`는 실제 ClickHouse에서 같은 인덱서 두 개를 동시에 돌리고 계속 중단시키면서 중복이나 누락이 없는지 확인한다. 두 테스트 모두 체인은 가짜를 쓰고, OS 프로세스를 죽이는 대신 실행 중인 엔진을 중간에 멈춘다.
