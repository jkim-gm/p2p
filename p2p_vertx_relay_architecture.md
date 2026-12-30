# Vert.x WebSocket + P2P 파일전송 + Relay 서버 통합 아키텍처 설계서

현장 환경(**Vert.x WebSocket 채팅 서버 + WPF P2P 클라이언트 + Ubuntu C++ Relay 서버**)을 기준으로 전체 흐름을 도식화하고, 현재 상태 설계의 누락·모순점 진단, Relay 연동, 장애/재시작/타 PC 로그인 복구, 로컬/서버 저장소, 보안 설계를 정리한 문서입니다.

---

## 1. 전체 시스템 아키텍처 & 상태 머신 도식화

### 1-1. 전체 컴포넌트 구성

```mermaid
flowchart TD
    subgraph ClientA["송신자 PC (A)"]
        UI_A["채팅 UI + P2PLib"]
        Sender["P2PSenderNode (TCP :9002)"]
        LocalA["로컬 상태 JSON (p2p_state_A.json)"]
    end

    subgraph ClientB["수신자 PC (B, C, D...)"]
        UI_B["채팅 UI + P2PLib"]
        Recv["P2PReceiver"]
        LocalB["로컬 상태 JSON + .part 파일"]
    end

    subgraph Server["중앙 서버 영역"]
        Vertx["Vert.x WebSocket 서버 (WSS)"]
        DB[("채팅 / P2P 상태 DB")]
        Relay["Ubuntu C++ Relay 데몬 (TCP :9002)"]
    end

    UI_A <-->|"1. 파일등록 / 상태 동기화 (WSS)"| Vertx
    UI_B <-->|"1. 푸시 수신 / 상태 보고 (WSS)"| Vertx
    Vertx <--> DB

    Recv <-->|"2-A. Direct P2P 우선 (TCP :9002, E2E 암호화)"| Sender
    Sender <-->|"2-B. Direct 실패 시 Outbound (TCP :9002)"| Relay
    Recv <-->|"2-B. Direct 실패 시 Outbound (TCP :9002)"| Relay
```

### 1-2. 현재 명세 기반 푸시 & 상태 전이 흐름

```mermaid
sequenceDiagram
    participant A as 송신자(A)
    participant V as Vert.x 서버 + DB
    participant B as 수신자(B)
    participant C as 수신자(C)

    Note over A,C: [1] 파일 등록
    A->>V: 파일 등록 (chId, msgId, IP, fileName, fileSize, regDate)
    V-->>A: 푸시 (송신자 상태=0 대기)
    V-->>B: 푸시 (수신자 상태=0 대기, A의 IP/파일정보/regDate)
    V-->>C: 푸시 (수신자 상태=0 대기, A의 IP/파일정보/regDate)

    Note over A,C: [2] 수신 시작 (B가 파일받기 클릭)
    B->>A: Direct TCP (:9002) 연결 + E2E ECDH + Handshake
    B->>V: 상태 보고 (from=B, target=A, status=1 수신중)
    V->>V: DB 갱신 (B=1, A는 유지)
    V-->>A: 푸시 (B=1)
    V-->>B: 푸시 (B=1)
    A->>V: 상태 보고 (from=A, target=A, status=1 전송중)
    V-->>A: 푸시 (A=1)

    Note over A,C: [3] 송신자 일시정지 (A가 일시정지 클릭)
    A->>V: 상태 보고 (from=A, target=null, status=3 송신일시정지)
    V->>V: DB 갱신 (A=3, 상태가 2,3,6이 아닌 수신자들 -> 7)
    V-->>B: 푸시 (status=7 송신자일시정지)
    V-->>C: 푸시 (status=7 송신자일시정지)
    A->>B: P2P 소켓 제어프레임 (Pause) -> 즉시 스트림 정지

    Note over A,C: [4] 송신자 일시정지 해제
    A->>V: 상태 보고 (from=A, target=null, status=0 전송대기)
    V-->>B: 푸시 (이전 상태 복귀)
    V-->>C: 푸시 (이전 상태 복귀)

    Note over A,C: [5] 수신 완료 (B 완료 -> 전체 완료 시 A 완료)
    B->>V: 상태 보고 (from=B, target=A, status=2 수신완료)
    V-->>A: 푸시 (B=2)
    V-->>B: 푸시 (B=2)
    Note over A: 모든 수신자 완료/취소 확인 시
    A->>V: 상태 보고 (from=A, target=A, status=2 전송완료)
    V-->>A: 푸시 (A=2)
```

### 1-3. 수신자 상태 전이도 (보완 반영 기준)

```mermaid
stateDiagram-v2
    [*] --> 대기_0: 파일 등록 푸시 (regDate 기준 30분 시작)
    대기_0 --> 수신중_1: 파일받기 클릭
    대기_0 --> 수신취소_3: 수신취소 클릭
    대기_0 --> 송신자취소_6: 송신자 취소 푸시
    대기_0 --> 송신자일시정지_7: 송신자 일시정지 푸시
    대기_0 --> 만료_8: regDate+30분 경과

    수신중_1 --> 수신완료_2: 100% 머지 완료 (전송중 만료 연장)
    수신중_1 --> 수신취소_3: 수신취소 클릭 (.part 삭제)
    수신중_1 --> 수신일시정지_4: 일시정지 클릭
    수신중_1 --> 연결끊김_5: 네트워크 단절 / 앱 강제종료
    수신중_1 --> 송신자취소_6: 송신자 취소 푸시 (.part 삭제)
    수신중_1 --> 송신자일시정지_7: 송신자 일시정지 푸시

    수신일시정지_4 --> 수신중_1: 이어받기 (만료 전만 허용)
    수신일시정지_4 --> 수신취소_3: 수신취소
    수신일시정지_4 --> 송신자취소_6: 송신자 취소 푸시
    수신일시정지_4 --> 송신자일시정지_7: 송신자 일시정지 푸시
    수신일시정지_4 --> 만료_8: regDate+30분 경과

    연결끊김_5 --> 수신중_1: 재접속 이어받기 (만료 전만 허용)
    연결끊김_5 --> 수신취소_3: 수신취소
    연결끊김_5 --> 만료_8: regDate+30분 경과

    송신자일시정지_7 --> 대기_0: 송신자 해제 (이전상태=0)
    송신자일시정지_7 --> 수신일시정지_4: 송신자 해제 (이전상태=1,4,5)
    송신자일시정지_7 --> 수신취소_3: 수신취소만 허용
    송신자일시정지_7 --> 송신자취소_6: 송신자 취소 푸시
    송신자일시정지_7 --> 만료_8: regDate+30분 경과
```

---

## 2. 현재 설계에서 발견된 부족·모순점 7가지

> [!WARNING]
> 아래 7가지는 실제 구현·운영 단계에서 **상태 꼬임, 무한 대기, 버튼 오동작**으로 직결되는 핵심 결함입니다. 개발 착수 전 반드시 합의/보완해야 합니다.

| # | 문제 항목 | 현재 명세의 문제점 | 권장 해결 방안 |
|---|---|---|---|
| **1** | **상태 코드 3·4 뒤바뀜 및 푸시 값 오타** | 송신자는 `3=일시정지, 4=취소`인데 수신자는 `3=취소, 4=일시정지`로 **서로 반대**. 또한 송신자 일시정지(`3`) 전송 시 *"푸시가 `6`으로 가며 상태가 `7`로 기록"* → `6`(취소)이 아닌 **`7`**로 내려가야 함. | 송·수신자 공통 코드표로 통일 권장 (`3=일시정지, 4=취소` 또는 명확한 Enum 분리) 및 푸시 값 **`7`**로 수정. |
| **2** | **상태 `7`(송신자 일시정지) UI 버튼 모순** | 송신자 측 설명엔 *"파일받기/일시정지/이어받기 모두 비활성화, 수신취소만 활성화"*라고 했으나, 수신자 측 `7` 설명엔 *"'이어받기' 버튼이 활성화됨"*으로 서로 충돌. | **송신자 일시정지(`7`) 동안에는 `수신취소`만 활성화**가 맞음. 송신자가 해제(`0`) 푸시를 보낸 뒤에만 `파일받기`/`이어받기` 활성화. |
| **3** | **송신자 일시정지 해제 시 `이전 상태` 유실** | 송신자가 `3`(일시정지)을 보내면 `0(대기)`, `1(전송중)`, `4(수신일시정지)`였던 수신자들이 모두 `7`로 덮어씌워짐. 해제(`0`) 시 원래 `0`이었는지 `1/4`였는지(이어받기 대상인지) 서버가 모름. | DB에 `prev_status` 컬럼을 보관해 해제 시 원복하거나, 수신자 클라이언트가 해제 푸시(`0`) 수신 시 **로컬 `.part` 존재 여부로 `대기(0)` vs `이어받기(4)`**를 판단해 UI 복구. |
| **4** | **비정상 단절(`5`) / 만료(`8`) 상태 누락** | 현재 `5`번이 비어 있음. 수신 중 PC가 강제 종료되거나 인터넷이 끊기면 DB에 **`1(수신중)`이 영원히 고착**되어 송신자도 영원히 `1(전송중)`에 갇힘. | **`5 = 연결끊김/오류(이어받기 가능)`** 추가. Vert.x WebSocket 끊김(`closeHandler`) 또는 P2P 단절 감지 시 `1` → `5`로 자동 전이. |
| **5** | **송신자 오프라인 시 대표 상태 집계 누락 (Race Condition)** | 수신자 완료(`2`)를 송신자 A 클라이언트가 받아서 다시 `target:A, status=2`를 보내는 구조. **마지막 수신자 완료 시점에 A가 잠시 끊겨 있거나, 2명이 동시에 완료**하면 A의 서버 상태가 `1`에 영원히 멈춤. | **Vert.x 서버가 수신자 상태 변경 시 송신자 대표 상태(`0`/`1`/`2`)를 DB 트랜잭션으로 직접 재계산**하는 것이 가장 안전. (클라이언트 주도 유지 시, A 재접속 시 서버 목록으로 강제 재계산 보정 필수) |
| **6** | **클라이언트 PC 시계 오차 & 전송 중 만료 연장 경계** | `regDate`와 클라이언트 로컬 `DateTime.Now`를 직접 비교하면 PC 시계가 5분 빠른 사용자는 25분 만에 만료됨. 또한 전송 중 30분이 넘은 뒤 네트워크가 끊기면 이어받기 허용 여부가 불명확. | ① Vert.x 접속/푸시 시 `serverNowUtc`를 함께 내려 **시간 오차(clockSkew) 보정**.<br>② **전송 중 연장 규칙 명시**: 전송 중에는 30분 지나도 완료까지 계속 진행하되, **만료 이후 중단(일시정지/단절) 시 재개 불가** (현재 `P2PTransferLib` 정책과 일치). |
| **7** | **P2P 소켓 제어 vs Vert.x 푸시 이중 경로 경합** | 일시정지/취소가 Vert.x WebSocket 푸시와 P2P TCP 제어 프레임 두 군데로 동시에 발생 가능. 예: `0(대기)` 상태에서는 P2P TCP가 아직 안 열려 있어 Vert.x 푸시만 오고, `1(전송중)`에서는 둘 다 옴. | **역할 명확화**:<br>- **Vert.x 푸시**: 상태 영속화(DB) + 오프라인/대기중 제어(0/4/6/7) + UI 동기화<br>- **P2P TCP 제어프레임**: 실시간 전송 스트림 즉각 정지/재개/취소.<br>- 수신자는 Vert.x에서 `6`/`7` 푸시를 받으면 로컬 `P2PReceiver`에도 즉시 `Cancel`/`Pause`를 멱등(idempotent)하게 반영. |

---

## 3. Vert.x + Direct P2P + Ubuntu Relay 서버 연동 설계

현장에는 **이미 Vert.x WebSocket과 `target: A` 라우팅이 존재**하므로, Relay 연동은 아래 두 가지 중 선택할 수 있습니다. 현장 특성상 **방안 1(Vert.x 1회 시그널링)**을 강력 추천합니다.

### 방안 비교

| 구분 | 방안 1: Vert.x `target:A` 릴레이 요청 (강력 추천) | 방안 2: 온디맨드 `SenderControl` (Vert.x 수정 0줄) |
|---|---|---|
| **평소 릴레이 연결 수** | **0개** (Direct 실패한 경우에만 연결) | 파일 등록 중인 송신자 수만큼만 일시 연결 |
| **보안 (HMAC 비밀키)** | **최상** (Vert.x 서버만 비밀키 보유, 클라이언트에 비밀키 없음) | 클라이언트에 비밀키 또는 발급 토큰 필요 |
| **Vert.x 변경량** | 매우 적음 (메세지 타입 1종: `P2P_RELAY_REQ` + HMAC 토큰 서명) | **0줄** |
| **동일 포트(`9002`) 사용** | 지원 (`Relay :9002` == `Direct :9002`) | 지원 (`Relay :9002` == `Direct :9002`) |

### 방안 1 (추천): Vert.x 시그널링 + Ubuntu Relay 연동 시퀀스

```mermaid
sequenceDiagram
    participant B as 수신자(B)
    participant A as 송신자(A)
    participant V as Vert.x 서버 (WSS)
    participant R as Ubuntu Relay (:9002)

    B->>A: 1. Direct TCP (:9002) 시도 (타임아웃 1.5~2초)
    Note over B,A: 방화벽/NAT/망분리로 Direct 실패!

    B->>V: 2. P2P_RELAY_REQ (chId, msgId, target=A)
    V->>V: 3. 권한 검증(채팅방 멤버 & 미만료) + 1회용 HMAC 토큰 생성
    V-->>B: 4-A. P2P_RELAY_INFO (relayHost, port=9002, token, expire, hmac)
    V-->>A: 4-B. P2P_RELAY_WAKE (relayHost, port=9002, token, expire, hmac)

    par 양쪽 모두 아웃바운드 TCP (:9002) 접속
        B->>R: 5-A. RELAY_HELLO (Role=Receiver, token, expire, hmac)
        A->>R: 5-B. RELAY_HELLO (Role=Sender, token, expire, hmac)
    end

    R->>R: 6. HMAC 검증 + max_concurrent_sessions 체크 + 속도 배분 (total_bw / N)
    R-->>B: 7-A. RELAY_OK (assignedSpeedKbps, sessionId)
    R-->>A: 7-B. RELAY_OK (assignedSpeedKbps, sessionId)

    Note over B,A: 8. 이후 기존 P2P E2E 암호화 (ECDH+AES256+HMAC128) + 64KB 스트리밍 그대로 통과 (splice Zero-Copy)
    A<<->>R: 암호화된 P2P 프레임
    R<<->>B: 암호화된 P2P 프레임
```

> [!TIP]
> 만약 Vert.x 서버에 `P2P_RELAY_REQ` 추가가 당장 어렵다면, 이미 구현된 `P2PRelayServer`의 `SenderControl`을 **온디맨드 모드**(파일 등록 시에만 열었다가 유효 파일 0개 시 자동 닫기)로 쓰다가 추후 Vert.x 시그널링으로 전환해도 **Ubuntu Relay 서버 바이너리는 그대로 100% 호환**됩니다.

---

## 4. 장애·재시작·네트워크 단절·타 PC 로그인 복구 및 저장소 설계

### 4-1. 서버 DB vs 클라이언트 로컬 저장소 (레지스트리 사용 여부)

> [!IMPORTANT]
> **Windows 레지스트리에는 전송 목록을 저장하지 마세요.**
> 레지스트리는 대용량 동적 목록(긴 유니코드 파일 경로, 다수 파일/상태 메타데이터) 저장에 부적합하고 권한·백업·디버깅 이슈가 큽니다. 대신 **서버 DB + 클라이언트 로컬 JSON 파일**로 역할을 명확히 분리해야 합니다.

| 저장소 | 보관 데이터 | 이유 (Single Source of Truth) |
|---|---|---|
| **Vert.x 서버 DB** | `chId`, `msgId`, `senderId`, **`senderPcId`**, `senderIp`, `port`, `fileName`, `fileSize`, **`fileHeadHash`**, `regDateUtc`, `expireDateUtc`, 멤버별 `status`, `prevStatus` | 모든 채팅방 멤버의 공용 상태, 만료 기준 시간, 재접속/타 PC 로그인 시 목록 복원의 원본 |
| **클라이언트 로컬 JSON** (`%LocalAppData%\YourApp\p2p_state_{userId}.json`) | **이 PC에만 의미 있는 물리 경로 매핑**<br>- 송신자: `(chId, msgId) -> localSourcePath, fileSize, fileLastWriteUtc`<br>- 수신자: `(chId, msgId) -> partFilePath, finalFilePath, expectedSize, regDateUtc` | 서버는 다른 PC의 로컬 경로(`D:\Work\a.zip`)를 알 수 없음. 같은 파일명 재전송 시 `(chId, msgId)`와 `.part`를 1:1 매칭 |
| **디스크 `.part` 파일** | 실제 수신 완료된 바이트 데이터 | 크래시 시점에 몇 청크까지 디스크에 안전하게 기록되었는지의 최종 기준 (`savedChunks = fileLength / 65536`) |

### 4-2. 예외 상황별 복구 시나리오

#### ① 수신자 프로그램 강제 종료(셧다운) / 네트워크 단절 후 재시작 (같은 PC)
1. 로그인 후 Vert.x 서버에서 내 미완료 수신 목록(`status in [0, 1, 4, 5, 7]`)을 로드.
2. 서버 DB에 **`1(수신중)`**으로 남아 있던 항목은 크래시로 끊긴 것이므로, 수신자가 재접속 시 즉시 **`5(연결끊김)` 또는 `4(수신일시정지)`**로 서버 상태를 보정.
3. 각 항목마다 **`.part` 4중 검증**을 실행(4-4절 참고)해 기존 진행률(`XX.X%`)을 계산.
4. 만료 여부(`serverNowUtc > regDateUtc + 30분`) 확인:
   - 미만료 + 유효 `.part` 있음 → UI에 **`이어받기 (XX.X%)`** 표시.
   - 미만료 + `.part` 없음 → UI에 **`파일받기 (0%)`** 표시.
   - 만료됨 → UI에 **`만료됨`** 표시 (이어받기/파일받기 비활성화).

#### ② 송신자 프로그램 강제 종료 / 네트워크 단절 후 재시작 (같은 PC)
1. 로그인 후 Vert.x 서버에서 내 미완료 송신 목록(`status in [0, 1, 3]`)을 로드.
2. `item.senderPcId == currentPcId` 확인 후, 로컬 `p2p_state_{userId}.json`에서 `localSourcePath` 조회.
3. 원본 파일 존재(`File.Exists`) + 크기/수정시간 일치 검증:
   - **정상 존재 & 미만료**: `P2PSenderNode.StartServer()` + `RegisterFile(chId, msgId, localSourcePath)` 자동 재등록!
   - **원본 삭제/변경됨**: UI에 `파일없음` 표기 + 서버에 `4(전송취소, target:null)` 발송해 수신자 대기 상태를 `6`으로 깔끔하게 종료.
4. 송신자 IP가 재부팅/DHCP로 바뀌었을 수 있으므로, **현재 IP가 DB의 `senderIp`와 다르면 서버에 최신 IP 갱신** (수신자가 이어받기 시 최신 IP로 접속).
5. 서버에 `1(전송중)`으로 남아 있었으나 현재 연결된 소켓이 0개이면 송신자 상태를 `0(전송대기)`로 보정.

#### ③ 로그아웃 후 **다른 PC(PC2)**에서 로그인한 경우 (Multi-PC)

```mermaid
flowchart TD
    Login["사용자 로그인 (PC2, currentPcId = PC2)"] --> Role{"송신 건인가 / 수신 건인가?"}

    Role -->|"송신 건 (senderId == 나)"| CheckPC{"item.senderPcId == PC2 ?"}
    CheckPC -->|"예 (같은 PC)"| RestoreSender["로컬 JSON 경로 매칭 -> 원본 확인 -> 자동 재등록"]
    CheckPC -->|"아니오 (PC1에서 등록)"| DiffPCSender["PC2에는 원본 파일 없음"]
    DiffPCSender --> Policy{"운영 정책 선택"}
    Policy -->|"안 A (권장): 즉시 취소 통보"| AutoCancel["PC2에서 안내 후 송신취소(6) 전송 -> 수신자 무한대기 방지"]
    Policy -->|"안 B: 전송불가 표기 유지"| MarkOtherPC["UI에 '다른 PC에서 전송 등록됨' 표시 (수신자는 PC1 복귀 전까지 대기/만료)"]

    Role -->|"수신 건 (수신자 == 나)"| CheckPart["PC2 로컬에 .part 없음 (0%)"]
    CheckPart --> CheckExp{"만료 전 & 송신자 온라인?"}
    CheckExp -->|"예"| FreshDL["PC2에서 0%부터 새로 다운로드 가능 ('파일받기')"]
    CheckExp -->|"아니오"| ShowExp["만료됨 / 송신자 오프라인 표시"]
```

- **핵심**: 클라이언트 설치/최초 실행 시 PC당 고유 GUID(`pcId`)를 `%LocalAppData%\YourApp\device_id`에 1회 생성해 두고, 송신 등록 시 `senderPcId`를 서버 DB에 함께 기록하면 **같은 PC 재시작 vs 다른 PC 로그인을 100% 정확히 구분**할 수 있습니다.

### 4-3. 이어받기 `.part` 파일 4중 검증 로직 (`regDate` 시간 검증 포함)

프로그램 재시작 후 디스크의 `.part` 파일이 **정말 이번 전송의 중단된 파일인지** 판별하려면 단순 `File.Exists`만으로는 부족합니다. 아래 4단계를 모두 통과해야 이어받기 대상으로 인정합니다.

```text
[검증 1] 로컬 매핑 우선 조회
  - p2p_state_{userId}.json에 (chId, msgId) -> partFilePath가 기록돼 있으면 그 경로 우선 확인
  - 없으면 다운로드 폴더에서 "{fileName}.part", "{base} (1){ext}.part", ... 후보 탐색

[검증 2] 타임스탬프 검증 (요구사항 핵심!)
  - partInfo.LastWriteTimeUtc >= regDateUtc (- 5초 clock-skew 허용오차)
  - 첫 메세지 등록(regDate) 이전에 만들어진 오래된 .part 파일은 무조건 무시!

[검증 3] 크기 & 청크 정합성 검증
  - 0 < partInfo.Length < totalFileSize
  - savedChunks = (int)(partInfo.Length / chunkSize)   // 불완전한 마지막 조각은 버림(SetLength)
  - savedChunks == 0 이면 0% 신규 수신으로 처리

[검증 4] (권장) 파일 동일성 검증 (Head Hash)
  - 송신자가 등록 시 원본 파일의 앞 64KB SHA-256 (fileHeadHash)을 메타데이터에 포함
  - 수신자가 이어받기 시작 전 .part 앞 64KB의 SHA-256과 비교 -> 불일치 시 다른 파일로 간주하고 0%부터 새로 수신!
```

> [!NOTE]
> `CreationTimeUtc` 대신 **`LastWriteTimeUtc`**를 주 기준으로 써야 합니다. Windows NTFS에는 **파일시스템 터널링(File System Tunneling)** 기능이 있어, 같은 이름의 파일을 삭제 후 15초 내 재생성하면 이전 파일의 `CreationTime`이 그대로 상속되기 때문입니다.

---

## 5. 3계층 보안 아키텍처 설계

채팅(Vert.x) + Direct P2P + Ubuntu Relay 전체 구간에 대한 위협 모델과 방어 설계입니다.

### 5-1. 계층별 보안 매트릭스

| 계층 | 통신 구간 | 위협 요소 | 적용 보안 대책 |
|---|---|---|---|
| **계층 1** | 클라이언트 ↔ Vert.x 서버 | 평문 도청, 타인 사칭(`target:null` 취소 공격), 채팅방 외 제3자 조회 | ① **WSS (TLS 1.2/1.3)** 강제<br>② 로그인 **JWT/세션 토큰** 인증<br>③ **서버 측 인가(Authorization) 필수 검증**: `chId` 소속 멤버 여부, `fromUserId == 세션소유자` 여부, 송신자 전용 상태(`3`,`4`/`6`,`7`)를 수신자가 위조 전송하지 못하도록 차단 |
| **계층 2** | 송신자 ↔ 수신자 (Direct & Relay 공통) | 패킷 스니핑, 데이터 변조, **중간자 공격(MITM)**, 무단 포트 접속(포트 9002 스캔), Path Traversal | ① **E2E 암호화**: Ephemeral ECDH(P-256) + AES-256-CBC + HMAC-SHA256-128 (릴레이 서버도 복호화 불가)<br>② **MITM & 무단접속 차단 (핵심 보강)**: Vert.x가 파일 등록 시 32바이트 1회용 **`p2pSessionKey`**를 생성해 WSS로 채팅방 멤버에게만 배포 → P2P 키 유도 시 `HKDF(ECDH_Secret \|\| p2pSessionKey)` 결합 + Handshake 인증 태그 검증!<br>③ **파일시스템 방어**: 수신자 `Directory.Delete` 제거 + `Path.GetFileName()` 경로 검증 |
| **계층 3** | 클라이언트 ↔ Ubuntu Relay 서버 | 오픈 릴레이 악용, 클라이언트 디컴파일로 `auth_secret` 탈취, 대역폭 고갈(DoS) | ① **비밀키 서버 격리**: `auth_secret`은 Vert.x 서버 + Ubuntu Relay 서버에만 두고 **클라이언트 바이너리에 넣지 않음** (Vert.x가 서명된 1회용 토큰만 발급)<br>② 토큰 만료(`ExpireUnixSec`) + 1회 사용 후 폐기<br>③ `max_concurrent_sessions` + `total_bandwidth_kbps` 하드캡<br>④ Admin 포트(`9191`)는 사내 관리망/`127.0.0.1`로 방화벽 차단 |

### 5-2. `p2pSessionKey`를 통한 MITM & 무단 다운로드 원천 차단 (초경량 보강)

현재 `P2PCryptoSession`은 ECDH만 수행하므로, 만약 사내망의 비인가 제3자가 송신자 IP:9002와 `(chId, msgId)`만 알아내면 접속할 수 있습니다. 이를 막는 가장 간단한 방법입니다:

1. **파일 등록 시**: Vert.x 서버(또는 송신자)가 32바이트 랜덤 `p2pSessionKey`를 생성해 **WSS 암호화 채널**로 해당 채팅방 멤버에게만 전달.
2. **P2P 연결 시**: `P2PCryptoSession`이 ECDH 공유 비밀(`sharedSecret`)에 `p2pSessionKey`를 섞어 키 유도:
   ```text
   masterSecret = HMAC-SHA256(key = p2pSessionKey, data = ecdhSharedSecret)
   ```
3. **효과**:
   - 채팅방 멤버가 아닌 제3자는 `p2pSessionKey`가 없으므로 Handshake 즉시 HMAC 검증 실패 → 연결 차단.
   - 중간자(MITM)가 ECDH 공개키를 바꿔치기해도 `p2pSessionKey`를 모르므로 복호화/위조 불가.
   - 별도 PKI/인증서 배포 없이 **코드 10줄 추가만으로 완벽한 상호 인증** 달성.

---

## 6. 다음 구현 시 권장 우선순위

1. **[필수 선행 합의]** 상태 코드 `3`/`4` 통일 여부, `5`(연결끊김) 추가 여부, 타 PC 로그인 시 송신 건 처리 정책(안 A vs 안 B) 결정.
2. **[P2PTransferLib 보강]**
   - `P2PReceiver.cs`의 위험한 `Directory.Delete(accidentalDirPath, true)` 제거 + `Path.GetFileName()` 경로 검증 추가.
   - `CheckPartialFileProgress` 및 `_resolveTargetFileName`에 **`regDateUtc` 타임스탬프 검증** + `fileHeadHash` 검증 추가.
   - `P2PCryptoSession`에 선택적 `p2pSessionKey` 바인딩 추가 (MITM + 무단접속 차단).
   - `P2PLocalStateStore` (`%LocalAppData%\...\p2p_state_{userId}.json` + `device_id`) 유틸 추가.
3. **[Vert.x + Relay 연동]**
   - Vert.x에 `P2P_RELAY_REQ` + 1회용 HMAC 토큰 발급 추가 (또는 당장 Vert.x 무수정 시 `P2PRelaySenderAgent` 온디맨드 모드 적용).
