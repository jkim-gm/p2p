Ran check if mRegDate exists in P2PTransferLib
Edited P2PStateStore.cs
Edited StateStoreVerify.cs
Ran compile and run updated state store verification tests

요청하신 3가지 사항을 모두 [P2PStateStore.cs](file:///e:/_antigravity/p2p/P2PTransferLib/P2PStateStore.cs) 한 파일에 반영했습니다(기존 라이브러리 파일 수정 없음).

---

### 반영 내용

1. **수신 복구 시 자동 이어받기 제거 → `Paused`(일시정지) + 진행률(%)만 복원**
   - `RestoreAndResumeReceiversAsync`를 제거하고 `RestoreReceivers(...)`로 단일화했습니다.
   - 재시작 시 `.part` 파일과 타임스탬프(`LastWriteTimeUtc >= mRegDate`)를 검증해 받은 청크 수·바이트·퍼센트(`mPartSavedPercentage`, `item.mProgressPercentage`)를 계산하고, **`P2PReceiver`에 `TransferStatus.Paused`(송신자 일시정지였다면 `PausedBySender`) 상태로만 등록**합니다(자동 접속 없음).
   - 사용자가 UI에서 **이어받기** 버튼을 눌렀을 때만 `ResumeReceiverAsync(receiver, chId, msgId, onExpired)`를 호출해 접속·이어받기를 시작합니다.

2. **수신/송신 파일 등록 해제 함수 추가**
   - 수신: `UnregisterReceiveAndRemoveState(receiver, chId, msgId, peerId = null, deletePartFile = false)`
     - `P2PReceiver.UnregisterFileToReceive` 호출 + 암호화 저장소에서 삭제(`RemoveReceiveState`) + 필요 시 `.part` 파일 정리까지 한 번에 처리합니다.
   - 송신: `UnregisterSendAndRemoveState(sender, chId, msgId)`
     - `P2PSenderNode.UnregisterFile` 호출 + 암호화 저장소에서 삭제(`RemoveSendState`).

3. **`mRegDate`(UTC string) 만료 체크 및 Vert.x 만료 상태 알림 지원**
   - `P2PSendStateRecord` / `P2PReceiveStateRecord` 및 복구 결과에 `mRegDate` 필드를 추가했습니다.
   - ISO-8601(`"2026-12-31T03:45:00Z"`), `"yyyy-MM-dd HH:mm:ss"`, `"yyyyMMddHHmmss"`, Unix Epoch 문자열을 모두 UTC로 파싱하는 `TryParseUtcRegDate`와 `ValidDuration`(기본 30분)으로 만료 여부를 판단합니다.
   - 운영 코드의 `RegisteredFileItem` / `P2PReceiverItem`에 `public string mRegDate` 프로퍼티가 이미 추가되어 있으면 자동으로 읽고 복원 시 채워주며, `UpdateSendState(item, regDateUtc)` / `UpdateReceiveState(item, regDateUtc)`로 직접 전달할 수도 있습니다.
   - **만료된 항목 처리**: `RestoreSenders` / `RestoreReceivers` 실행 시 `mRegDate` 기준으로 만료된 항목은 **`P2PSenderNode`/`P2PReceiver`에 추가하지 않고** 로컬 저장소에서 제거한 뒤, `onExpired` 콜백과 결과(`mIsExpired = true`, `mNeedsServerExpiredUpdate = true`)로 넘겨주어 **Vert.x 서버에 만료 상태만 업데이트**할 수 있습니다.

---

### 호출 예시

```csharp
var store = P2PStateStore.Instance;
store.ValidDuration = TimeSpan.FromMinutes(30);
store.Initialize(myUserId, appFolderName: "MyChatClient");
store.Attach(P2PSenderNode.Instance, P2PReceiver.Instance);

// 1) 송신 복구: 만료 건은 추가 안 하고 Vert.x만 업데이트, 유효 건은 Ready로 재등록
var restoredSends = store.RestoreSenders(
    P2PSenderNode.Instance,
    restorePausedAsReady: true,
    onExpired: exp =>
    {
        // Vert.x 서버에 만료 상태 업데이트 (exp.mChId, exp.mMsgId, exp.mRegDate)
    });
P2PSenderNode.Instance.StartServer(9002, "0.0.0.0");

// 2) 수신 복구: 만료 건은 추가 안 하고 Vert.x만 업데이트, 유효 건은 Paused + .part 진행률(%)로만 복원
var restoredRecvs = store.RestoreReceivers(
    P2PReceiver.Instance,
    checkPartTimestamp: true,
    onExpired: exp =>
    {
        // Vert.x 서버에 만료 상태 업데이트 (exp.mChId, exp.mMsgId, exp.mRegDate)
    });

// UI 표시 예시:
// foreach (var r in restoredRecvs.Where(x => x.mIsRestored))
//     ShowPausedItem(r.mChId, r.mMsgId, r.mPartSavedPercentage); // 상태: Paused, 진행률: r.mPartSavedPercentage%

// 3) 사용자가 UI에서 [이어받기] 클릭 시에만 접속 시작 (대기 중 만료됐으면 접속 안 하고 onExpired 호출)
await store.ResumeReceiverAsync(
    P2PReceiver.Instance, chId, msgId,
    onExpired: exp =>
    {
        // Vert.x 서버에 만료 상태 업데이트
    });

// 4) 수신 / 송신 파일 등록 해제 시
store.UnregisterReceiveAndRemoveState(P2PReceiver.Instance, chId, msgId, deletePartFile: true);
store.UnregisterSendAndRemoveState(P2PSenderNode.Instance, chId, msgId);
```

---

### 검증 결과
- `csc` (`.NET 4.6.1`, C# 7.3, `/warn:4`) 컴파일 **오류 0 / 경고 0**
- 통합 검증 **26/26 통과**:
  - `mRegDate` UTC 포맷 파싱 및 만료 판단
  - 수신 복구 시 자동 접속 없이 `Paused` 상태 + `.part` 진행률(9/32 청크)만 복원 → 수동 `ResumeReceiverAsync` 호출 시 9번 청크부터 이어받아 완료(SHA-256 100% 일치) + 완료 후 자동 삭제
  - `mRegDate` 만료 건은 송신/수신 모두 등록 제외 + 로컬 삭제 + `onExpired` 콜백 호출 확인
  - `UnregisterReceiveAndRemoveState` / `UnregisterSendAndRemoveState` 정상 동작 확인
