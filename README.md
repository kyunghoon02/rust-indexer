# rust-indexer

블록체인 데이터를 빠짐없이, 중복 없이 저장하는 Rust 인덱싱 엔진입니다.
프로세스가 죽거나, 체인이 reorg되거나, RPC가 로그를 빠뜨려도 최종 결과는 정식 체인을 처음부터 끊김 없이 인덱싱한 것과 같습니다.

현재는 ERC-20 `Transfer` 이벤트를 PostgreSQL에 저장합니다.

## 실행

```powershell
docker compose up -d --wait
$env:DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/indexer"
$env:ETH_RPC_URL = "https://..."
cargo run --release -- run --config indexer.example.yaml
```

예제 설정은 과거 블록을 읽으므로 아카이브 조회가 되는 RPC가 필요합니다.
`end_block`을 빼면 새 블록을 계속 따라갑니다. `Ctrl+C`로 멈추고 다시 실행하면 이어서 진행합니다.
로그 수준은 `RUST_LOG`로 바꿉니다.

## 구조

```
Source ×N  →  순서 복원  →  연결 확인  →  Processor  →  Sink
 병렬 수집     buffered     parent hash    순수 함수     데이터 + 커서를 한 트랜잭션에 커밋
                               │ 끊김
                               └→ 공통 조상까지 롤백한 뒤 다시 수집
```

확정된(finalized) 블록은 여러 개씩 묶어서, 그 이후 블록은 하나씩 커밋합니다.

| 크레이트 | 역할 |
|---|---|
| `crates/core` | 엔진과 `Source` / `Processor` / `Sink` trait. 체인과 저장소를 모름 |
| `crates/evm` | JSON-RPC 수집, ERC-20 디코딩 |
| `crates/postgres` | PostgreSQL 저장 |
| `crates/cli` | YAML 설정, 실행 파일 |
| `crates/bench` | 벤치마크 |

## 보장하는 것

- **중복과 누락 없음**: 데이터와 커서(블록 번호, 해시)를 한 트랜잭션에 저장합니다.
- **동시 실행 방지**: 커밋할 때 저장된 커서가 예상과 다르면 실패합니다. 같은 스트림을 두 번 띄워도 데이터가 섞이지 않습니다.
- **Reorg 자동 복구**: 새 블록이 저장된 블록과 이어지지 않으면 공통 조상까지 한 트랜잭션으로 되돌립니다. 확정된 블록이 바뀐 경우에는 데이터를 지우지 않고 멈춥니다.
- **누락 감지**: RPC가 에러 없이 빠뜨린 로그를 찾아 영수증에서 복구합니다. 수준은 아래 `verify`로 정합니다.
- **설정 변경 감지**: 체인, 컨트랙트, 시작 블록, 테이블이 바뀐 스트림은 이어서 실행하지 않습니다.

### `verify`

| 값 | 찾아내는 것 | 비용 |
|---|---|---|
| `none` | 없음. RPC를 그대로 믿음 | 묶음당 요청 3개 |
| `bloom` (기본값) | 로그가 통째로 빠진 블록 | 모든 블록의 헤더. 배치로 묶어 요청 |
| `receipts` | 모든 누락과 변조. `receiptsRoot`로 증명 | 블록마다 전체 영수증 전송 |

`receipts`와 `bloom`의 복구에는 `eth_getBlockReceipts`를 지원하는 RPC가 필요합니다.
헤더 자체는 RPC를 믿습니다. 영수증 형식이 이더리움과 다른 체인(일부 L2)에서는 `none`만 쓸 수 있습니다.

## 성능

RPC마다 한도가 다르고 에러 형식도 제각각이라, 엔진이 실제로 성공한 크기를 보고 스스로 맞춥니다.

- **조회 범위**: `batch_size`에서 시작해 `max_batch_size`까지 늘리고, 거부되면 나눠서 다시 요청합니다. 한 묶음이 1만 건을 넘어도 줄입니다. 둘을 같은 값으로 두면 크기가 고정됩니다.
- **헤더 배치**: 헤더를 한 HTTP 요청에 `max_header_batch`개까지 묶고, 거부되면 줄입니다.
- **Rate limit**: 걸리면 모든 요청이 함께 잠시 멈추고, 거부된 요청만 다시 보냅니다.
- **적재**: PostgreSQL `COPY`를 씁니다.

벤치마크는 응답에 50ms가 걸리는 가상 노드와 실제 PostgreSQL을 사용합니다.

```powershell
$env:DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/indexer"
cargo run --release -p indexer-bench
```

개발 PC 한 대에서 잰 값입니다. 절댓값보다 비율을 보세요. 대량 적재는 실행마다 20% 넘게 달라집니다.

| 시나리오 | 이전 | 현재 |
|---|---:|---:|
| 적재만, 1만 행씩 | 138,000 행/초 | 189,000 행/초 |
| 적재만, 1행씩 | 218 커밋/초 | 267 커밋/초 |
| 블록당 로그 100개, `none` | 982 블록/초 | 1,111 블록/초 |
| 블록당 로그 100개, `bloom` | 119 블록/초 | 1,027 블록/초 |
| 10블록당 로그 1개, `none` | 4,040 블록/초 | 32,033 블록/초 |
| 10블록당 로그 1개, `bloom` | 126 블록/초 | 2,923 블록/초 |
| 위와 같고 범위 100, 배치 3으로 제한된 노드 | 125 블록/초 | 266 블록/초 |

## 아직 안 되는 것

- **블록 안의 일부 로그만 빠진 경우**: `bloom`으로는 감지하지 못합니다. `receipts`를 쓰세요.
- **수집과 적재의 동시 진행**: 커밋하는 동안에는 새 요청을 보내지 않습니다. 로그가 많은 컨트랙트에서는 이 부분이 다음 병목입니다.

## 테스트

```powershell
cargo test --workspace
```

PostgreSQL과, Anvil에서 실제 reorg를 일으키는 테스트까지 포함하려면:

```powershell
docker compose --profile test up -d --wait
$env:TEST_DATABASE_URL = "postgres://indexer:indexer@127.0.0.1:5433/indexer"
$env:TEST_ANVIL_URL = "http://127.0.0.1:8546"
cargo test --workspace -- --include-ignored
```

`crates/core/tests/engine.rs`의 chaos 테스트는 reorg, 프로세스 종료, 요청 실패를 무작위로 섞은 시나리오 1,000개에서 최종 결과가 정식 체인과 같은지 확인합니다. 실패하면 출력된 시드로 그대로 재현할 수 있습니다.
