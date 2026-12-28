# 안정성 시험

[open-indexer-benchmark](https://github.com/enviodev/open-indexer-benchmark)의 reliability 시험에 이 인덱서를 넣어 돌리는 데 필요한 파일이다. 이 벤치마크는 Envio가 운영한다.

시험은 가짜 체인을 만들어 놓고 DB를 재시작하거나, 인덱서를 강제 종료하거나, 체인을 되돌리거나, RPC가 오류를 내게 한다. 그런 다음 DB에 남은 데이터가 체인과 같은지 확인한다. 한 항목을 3번 돌려 모두 통과해야 통과로 센다.

## 실행

Linux(WSL 포함), Docker, Node 24, `psql`, Rust가 필요하다.

```sh
reliability/run.sh                              # 전체
reliability/run.sh --group=reorgs --repeats=1   # 일부만 한 번
```

벤치마크의 `f10cfbc` 커밋(2026-12-21)을 `target/reliability`에 받아서 아래 파일을 넣고 실행한다. 다른 폴더를 쓰려면 `RELIABILITY_DIR`로 정한다. 실행할 때마다 이 커밋 상태로 되돌리므로, 그 폴더에서 벤치마크 코드를 고쳤다면 사라진다.

| 파일 | 역할 |
|---|---|
| `driver.ts` | 인덱서를 띄우고, 멈추고, 진행 상황을 읽는 방법 |
| `project/indexer.yaml` | 시험용 컨트랙트의 이벤트 설정 |
| `project/views.sql` | 주소별 잔액과 토큰 정보를 보여 주는 뷰 |
| `apply.mjs` | 벤치마크에 이 인덱서를 등록하고, 아래 세 군데를 고침 |

다른 도구는 핸들러에서 주소별 잔액을 계산해 저장한다. 이 인덱서는 이벤트만 저장하므로, 저장된 전송을 합산하는 뷰를 만들어 같은 검사를 받는다.

## 벤치마크에서 고친 부분

1. 블록 헤더에 `mixHash`를 넣었다. 이더리움 JSON-RPC 명세의 필수 필드인데 가짜 체인에는 없어서, 이 인덱서가 쓰는 alloy가 헤더를 읽지 못한다.
2. `finalized` 블록을 최신 블록보다 64블록 뒤로 두었다. 가짜 체인은 최신 블록을 finalized라고 답한 뒤에 그 블록을 되돌린다. 이 인덱서는 노드가 finalized라고 한 블록은 되돌리지 않고 에러를 내므로([Reorg](../README.md#reorg)), 고치지 않으면 reorg 시험을 받을 수 없다. Envio와 Ponder는 노드의 finalized를 쓰지 않고, 되돌릴 수 있는 범위를 설정으로 정한다.
3. `eth_getBlockReceipts`가 블록 해시도 받게 했다. 명세는 번호와 해시를 모두 허용하는데 가짜 체인은 번호만 받는다. 이 인덱서는 다른 포크의 영수증을 받지 않으려고 해시로 요청한다.

## 시험하지 않는 항목

새 블록을 WebSocket으로 구독하지 않으므로, 구독이 끊겼을 때를 보는 2개 항목은 해당하지 않는다.
