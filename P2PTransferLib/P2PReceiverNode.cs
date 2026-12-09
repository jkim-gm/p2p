using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace P2PTransferLib
{
    /// <summary>
    /// 개별 수신 작업(Receiver 인스턴스 1개)의 상태, 유효시간 및 제어 정보를 담는 클래스
    /// </summary>
    public class P2PReceiverItem
    {
        public string TaskKey { get; set; }
        public string ServerIp { get; set; }
        public int ServerPort { get; set; }
        public string PeerId { get; set; }      // 사번
        public string PeerName { get; set; }    // 이름
        public string ChId { get; set; }        // 채널ID (chID)
        public string MsgId { get; set; }       // 파일ID (msgID)
        public string FileName { get; set; }
        public string DownloadFolder { get; set; }
        public long FileSize { get; set; }
        public int CurrentChunkIndex { get; set; }
        public int TotalChunks { get; set; }
        public double ProgressPercentage => TotalChunks > 0 ? Math.Min(100.0, CurrentChunkIndex * 100.0 / TotalChunks) : 0.0;
        public TransferStatus Status { get; set; }
        public P2PErrorCode LastErrorCode { get; set; }
        public string LastErrorMessage { get; set; }
        public string SavedFilePath { get; set; }
        public string PartFilePath { get; set; }
        public DateTime StartedTime { get; set; }
        public DateTime ExpireTimeUtc { get; set; }
        public bool IsMissingNotified { get; set; }
        public bool IsExpiredNotified { get; set; }

        /// <summary>
        /// 30분 유효시간이 만료되었는지 여부
        /// </summary>
        public bool IsExpired => ExpireTimeUtc != DateTime.MinValue && DateTime.UtcNow > ExpireTimeUtc;

        /// <summary>
        /// 남은 유효시간 (TimeSpan)
        /// </summary>
        public TimeSpan RemainingValidTime
        {
            get
            {
                if (ExpireTimeUtc == DateTime.MinValue) return TimeSpan.Zero;
                var rem = ExpireTimeUtc - DateTime.UtcNow;
                return rem.TotalSeconds > 0 ? rem : TimeSpan.Zero;
            }
        }

        /// <summary>
        /// 남은 유효시간 표시 문자열 (예: "29:45 남음", "전송완료", "00:00 (만료됨)")
        /// </summary>
        public string RemainingValidTimeText
        {
            get
            {
                if (Status == TransferStatus.Completed) return "전송완료";
                if (Status == TransferStatus.FileMissing) return "파일없음";
                if (Status == TransferStatus.Cancelled) return "취소됨";
                if (Status == TransferStatus.PausedBySender) return IsExpired ? "송신자 일시정지 (만료됨)" : "송신자 일시정지";
                if (Status == TransferStatus.Disconnected) return IsExpired ? "연결 끊김 (만료됨)" : "연결 끊김 (이어받기 가능)";
                if (ExpireTimeUtc == DateTime.MinValue) return "확인중";
                if (IsExpired) return "00:00 (만료됨)";
                var rem = RemainingValidTime;
                return $"{(int)rem.TotalMinutes:D2}:{rem.Seconds:D2} 남음";
            }
        }

        /// <summary>
        /// 다운로드 완료된 파일이 디스크에서 삭제/이동되었는지 및 유효시간이 만료되었는지 최신 상태로 갱신합니다.
        /// (단, 이미 다운로드 중(Transferring/Merging)인 전송은 만료 시간이 지나도 끝까지 계속 진행됩니다.)
        /// </summary>
        public void RefreshStatus()
        {
            if (Status == TransferStatus.Completed && !string.IsNullOrEmpty(SavedFilePath))
            {
                if (!File.Exists(SavedFilePath))
                {
                    Status = TransferStatus.FileMissing;
                }
            }

            if (Status != TransferStatus.Completed && Status != TransferStatus.FileMissing &&
                Status != TransferStatus.Cancelled && Status != TransferStatus.Transferring &&
                Status != TransferStatus.Merging && IsExpired)
            {
                Status = TransferStatus.Expired;
            }
        }

        internal TcpClient Client { get; set; }
        internal NetworkStream Stream { get; set; }
        internal P2PCryptoSession Crypto { get; set; }
        internal SemaphoreSlim WriteLock { get; } = new SemaphoreSlim(1, 1);
        internal CancellationTokenSource Cts { get; set; }
        internal long LastProgressTick { get; set; }
        internal bool IsPaused { get; set; }          // 수신자(본인)가 일시정지함
        internal bool IsPausedBySender { get; set; }  // 송신자가 일시정지함
        internal bool IsCancelled { get; set; }
        internal bool IsTerminatedByControl { get; set; }
    }

    /// <summary>
    /// P2P 수신자(클라이언트) 자동 리스트 관리 모듈
    /// - StartDownloadAsync()를 호출할 때마다 P2PReceiverItem 객체가 생성되어 내부 리스트(_receiverMap)에 자동 등록됩니다.
    /// - CheckPartialFileProgress() 또는 CheckPartialProgressFromServerAsync()를 통해 기존에 받다 중지된 파일이 몇 퍼센트 받아졌는지 사전 확인할 수 있습니다.
    /// - 미등록 파일 요청, 네트워크 접속 불가, 타임아웃, 유효시간 만료, 디스크 권한 오류 등 모든 오류에 대해 상세 메시지를 제공합니다.
    /// </summary>
    public class P2PReceiverNode : IDisposable
    {
        /// <summary>
        /// 어디서든 접근 가능한 글로벌 수신 매니저 싱글톤 인스턴스
        /// </summary>
        public static P2PReceiverNode Instance { get; } = new P2PReceiverNode();

        /// <summary>
        /// 수신 중(Transferring)일 때 OnProgress 이벤트 및 로그를 발생시키는 최소 시간 간격 (밀리초 단위, 기본값: 500ms = 0.5초)
        /// </summary>
        public double ProgressIntervalMs { get; set; } = 500.0;

        /// <summary>
        /// 수신 등록 파일의 기본 유효시간 (기본값: 30분, 서버 HandshakeAck 수신 시 서버의 실제 만료시각으로 자동 동기화됨)
        /// </summary>
        public TimeSpan ValidDuration { get; set; } = TimeSpan.FromMinutes(30);

        /// <summary>
        /// 서버 접속 타임아웃 (밀리초 단위, 기본 5000ms = 5초)
        /// </summary>
        public int ConnectTimeoutMs { get; set; } = 5000;

        // 여러 개의 수신 작업(Receiver)을 자동으로 관리하는 스레드 안전 컬렉션 (Key: "{peerId}_{chId}_{msgId}_{folder}")
        private readonly ConcurrentDictionary<string, P2PReceiverItem> _receiverMap = new ConcurrentDictionary<string, P2PReceiverItem>();
        private readonly object _fileNameResolveLock = new object();

        /// <summary>
        /// 단순 로그 출력 이벤트
        /// </summary>
        public event Action<string> OnLog;

        /// <summary>
        /// 진행 상태 및 완료/취소/오류/파일없음(FileMissing) 이벤트
        /// </summary>
        public event EventHandler<TransferProgressEventArgs> OnProgress;

        /// <summary>
        /// 상세 오류 이벤트 (미등록 파일 요청, 네트워크 접속 실패, 잘못된 파라미터, 무결성 오류 등 발생 시 호출됨)
        /// </summary>
        public event EventHandler<P2PErrorEventArgs> OnError;

        /// <summary>
        /// [수신 파일 목록 조회 1]
        /// 현재 등록되어 관리 중인 모든 Receiver 목록을 리스트로 반환합니다.
        /// 조회 시 자동으로 완료된 파일의 디스크 존재 여부('파일없음')와 유효시간(30분) 만료 상태를 최신으로 갱신하여 반환합니다.
        /// </summary>
        public List<P2PReceiverItem> GetReceiverList(string chId = null)
        {
            var list = _receiverMap.Values.OrderBy(x => x.StartedTime).ToList();
            foreach (var item in list)
            {
                item.RefreshStatus();
            }

            if (!string.IsNullOrWhiteSpace(chId))
            {
                list = list.Where(x => x.ChId == chId.Trim()).ToList();
            }
            return list;
        }

        /// <summary>
        /// [수신 파일 목록 조회 2]
        /// 현재 전송(또는 대기/일시정지) 진행 중인 활성 Receiver 목록만 리스트로 반환합니다.
        /// </summary>
        public List<P2PReceiverItem> GetActiveReceiverList(string chId = null)
        {
            return GetReceiverList(chId)
                .Where(x => x.Status == TransferStatus.WaitingQueue ||
                            x.Status == TransferStatus.Transferring ||
                            x.Status == TransferStatus.Paused ||
                            x.Status == TransferStatus.PausedBySender ||
                            x.Status == TransferStatus.Merging)
                .ToList();
        }

        /// <summary>
        /// 특정 (chId, msgId, peerId) 수신 항목을 목록에서 등록 해제(Unregister)합니다.
        /// 진행 중인 경우 취소 후 목록에서 제거합니다.
        /// </summary>
        public bool UnregisterReceiver(string chId, string msgId, string peerId = null)
        {
            CancelDownload(chId, msgId, peerId);

            int removedCount = 0;
            foreach (var kv in _receiverMap.ToList())
            {
                var item = kv.Value;
                if ((string.IsNullOrEmpty(chId) || item.ChId == chId.Trim()) &&
                    (string.IsNullOrEmpty(msgId) || item.MsgId == msgId.Trim()) &&
                    (string.IsNullOrEmpty(peerId) || item.PeerId == peerId.Trim()))
                {
                    if (_receiverMap.TryRemove(kv.Key, out _))
                    {
                        removedCount++;
                        Log($"[수신 등록 해제(Unregister)] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 수신 목록에서 제거됨.");
                    }
                }
            }
            return removedCount > 0;
        }

        /// <summary>
        /// 완료되었거나 취소된 Receiver 항목들을 목록에서 정리합니다.
        /// </summary>
        public void RemoveFinishedReceivers()
        {
            foreach (var kv in _receiverMap.ToList())
            {
                kv.Value.RefreshStatus();
                if (kv.Value.Status == TransferStatus.Completed || kv.Value.Status == TransferStatus.Cancelled ||
                    kv.Value.Status == TransferStatus.Expired || kv.Value.Status == TransferStatus.FileMissing)
                {
                    _receiverMap.TryRemove(kv.Key, out _);
                }
            }
        }

        // =========================================================================
        // [기존에 받다가 중지된 파일(.part)이 있는지 및 몇 퍼센트(%) 받았었는지 확인하는 API]
        // =========================================================================

        /// <summary>
        /// [중지된 파일 퍼센트 확인 1 - 로컬 파일명/크기로 즉시 확인]
        /// 다운로드 폴더와 파일명(및 전체 파일 크기)을 지정하면, 기존에 받다가 중지된 파일(.part)이 있는지와
        /// 몇 퍼센트(SavedPercentage) 받았었는지 즉시 확인하여 반환합니다.
        /// </summary>
        public PartialDownloadCheckResult CheckPartialFileProgress(string downloadFolder, string fileName, long totalFileSize, int chunkSize = 64 * 1024)
        {
            var result = new PartialDownloadCheckResult
            {
                FileName = fileName,
                TotalBytes = totalFileSize
            };

            if (string.IsNullOrWhiteSpace(downloadFolder) || string.IsNullOrWhiteSpace(fileName))
            {
                result.SummaryMessage = "다운로드 폴더 또는 파일명이 지정되지 않았습니다.";
                return result;
            }

            try
            {
                if (chunkSize <= 0) chunkSize = 64 * 1024;
                int totalChunks = totalFileSize > 0 ? (int)((totalFileSize + chunkSize - 1) / chunkSize) : 1;
                result.TotalChunks = totalChunks;

                SplitDirectoryAndFileName(downloadFolder, fileName, out string actualDir, out string actualFileName);
                string finalPath = Path.Combine(actualDir, actualFileName);
                string partPath = finalPath + ".part";
                result.FileName = actualFileName;
                result.FinalFilePath = finalPath;
                result.PartFilePath = partPath;

                // 1) 받다가 중지된 .part 파일이 존재하는 경우
                if (File.Exists(partPath))
                {
                    long partLen = new FileInfo(partPath).Length;
                    int savedChunks = GetSavedChunkIndexFromPartFile(partPath, chunkSize, totalFileSize, totalChunks);
                    long validSavedBytes = totalFileSize > 0 ? Math.Min(totalFileSize, (long)savedChunks * chunkSize) : partLen;
                    double pct = totalFileSize > 0
                        ? Math.Min(100.0, validSavedBytes * 100.0 / totalFileSize)
                        : 0.0;

                    result.HasPartialFile = true;
                    result.SavedBytes = validSavedBytes;
                    result.SavedChunkCount = savedChunks;
                    result.SavedPercentage = pct;
                    result.SummaryMessage = totalFileSize > 0
                        ? $"[중지된 파일 발견] '{fileName}' -> 기존 수신 진행률: {pct:0.0}% ({savedChunks}/{totalChunks} 패킷, {P2PSenderNode.FormatBytes(validSavedBytes)} / {P2PSenderNode.FormatBytes(totalFileSize)}) - 이어받기 가능"
                        : $"[중지된 파일 발견] '{fileName}' -> 기존 수신 용량: {P2PSenderNode.FormatBytes(partLen)} ({savedChunks} 패킷 완료) - 이어받기 가능";

                    Log(result.SummaryMessage);
                    return result;
                }

                // 2) 이미 최종 완료된 파일이 존재하는 경우
                if (File.Exists(finalPath))
                {
                    long finalLen = new FileInfo(finalPath).Length;
                    if (totalFileSize <= 0 || finalLen == totalFileSize)
                    {
                        result.IsAlreadyCompleted = true;
                        result.SavedBytes = finalLen;
                        result.SavedChunkCount = totalChunks;
                        result.SavedPercentage = 100.0;
                        result.SummaryMessage = $"[완료된 파일 존재] '{fileName}' 파일은 이미 100% ({P2PSenderNode.FormatBytes(finalLen)}) 다운로드 완료되어 있습니다.";
                        Log(result.SummaryMessage);
                        return result;
                    }
                }

                // 3) 기존에 받던 파일이 없는 경우
                result.HasPartialFile = false;
                result.SavedPercentage = 0.0;
                result.SummaryMessage = $"[신규 수신 대상] '{fileName}' -> 기존에 받다 중지된 파일(.part)이 없습니다. (0.0% 부터 새로 수신)";
                Log(result.SummaryMessage);
                return result;
            }
            catch (Exception ex)
            {
                result.SummaryMessage = $"중지된 파일 확인 중 오류 발생: {ex.Message}";
                return result;
            }
        }

        /// <summary>
        /// [중지된 파일 퍼센트 확인 2 - 서버에 chID/msgID로 조회하여 로컬 중지 파일 퍼센트 확인]
        /// 수신자가 파일명을 모르고 chID(채널ID)와 msgID(파일ID)만 지정했을 때,
        /// 서버에서 파일 메타데이터(파일명, 전체 크기)를 조회한 뒤 로컬 폴더에 받다 중지된 .part 파일이 몇 퍼센트(%) 받아져 있는지 확인합니다.
        /// </summary>
        public async Task<PartialDownloadCheckResult> CheckPartialProgressFromServerAsync(
            string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder)
        {
            var result = new PartialDownloadCheckResult { ChId = chId, MsgId = msgId };

            if (!ValidateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out string validationError))
            {
                result.SummaryMessage = validationError;
                return result;
            }

            // 먼저 현재 메모리 리스트(_receiverMap)에 등록된 항목이 있고 파일명을 이미 알고 있다면 즉시 로컬 확인
            string taskKey = $"{chId.Trim()}_{msgId.Trim()}";
            if (_receiverMap.TryGetValue(taskKey, out var existingItem) && !string.IsNullOrEmpty(existingItem.FileName) && existingItem.FileSize > 0)
            {
                var localRes = CheckPartialFileProgress(downloadFolder, existingItem.FileName, existingItem.FileSize);
                localRes.ChId = chId;
                localRes.MsgId = msgId;
                return localRes;
            }

            // 서버에 QueryMetaOnly 명령으로 파일명/전체크기를 물어봐서 로컬 .part 파일의 퍼센트 계산
            using (var client = new TcpClient())
            {
                client.NoDelay = true;
                try
                {
                    await ConnectWithTimeoutAsync(client, serverIp.Trim(), serverPort, ConnectTimeoutMs).ConfigureAwait(false);
                    NetworkStream stream = client.GetStream();

                    var hsReq = new HandshakeRequest
                    {
                        PeerId = peerId.Trim(),
                        PeerName = peerName.Trim(),
                        ChId = chId.Trim(),
                        MsgId = msgId.Trim()
                    };

                    using (var cts = new CancellationTokenSource(ConnectTimeoutMs))
                    using (var crypto = await P2PCryptoSession.CreateAsClientAsync(stream, cts.Token).ConfigureAwait(false))
                    {
                        await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.QueryMetaOnly, 0, FrameStreamHelper.SerializeJson(hsReq), cts.Token).ConfigureAwait(false);
                        P2PFrame ackFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, cts.Token).ConfigureAwait(false);

                        if (ackFrame == null)
                        {
                            result.SummaryMessage = "서버로부터 파일 정보 응답을 받지 못했습니다.";
                            Log("[사전 조회 오류] " + result.SummaryMessage);
                            return result;
                        }

                        if (ackFrame.Command == P2PCommand.Cancel)
                        {
                            result.SummaryMessage = string.IsNullOrWhiteSpace(ackFrame.GetPayloadText())
                                ? "송신자에 의해 전송이 취소된 파일입니다."
                                : ackFrame.GetPayloadText();
                            Log("[사전 조회 안내] " + result.SummaryMessage);
                            return result;
                        }

                        if (ackFrame.Command == P2PCommand.Error)
                        {
                            ParseServerErrorAndNotify(ackFrame.GetPayloadText(), chId, msgId, peerId, peerName, out _, out string parsedMsg);
                            result.SummaryMessage = parsedMsg;
                            return result;
                        }

                        var meta = FrameStreamHelper.DeserializeJson<HandshakeResponse>(ackFrame.GetPayloadText());
                        if (meta == null)
                        {
                            result.SummaryMessage = "서버 파일 메타데이터 파싱에 실패했습니다.";
                            return result;
                        }

                        var checkRes = CheckPartialFileProgress(downloadFolder, meta.FileName, meta.FileSize, meta.ChunkSize);
                        checkRes.ChId = chId;
                        checkRes.MsgId = msgId;
                        return checkRes;
                    }
                }
                catch (Exception ex)
                {
                    string errMsg = $"서버({serverIp}:{serverPort})에 접속하여 파일 정보를 확인할 수 없습니다: {ex.Message}";
                    RaiseError(P2PErrorCode.ConnectionFailed, chId, msgId, peerId, peerName, errMsg, ex);
                    result.SummaryMessage = errMsg;
                    return result;
                }
            }
        }

        /// <summary>
        /// [1단계: 수신 파일 등록]
        /// 다운로드할 파일 정보(서버 주소, 사번/이름, chID, msgID, 저장 폴더 등)를 수신 목록에 등록만 합니다. (다운로드는 아직 시작하지 않음)
        /// 등록 후 실제 다운로드를 시작하려면 StartDownloadAsync(chId, msgId)를 호출하세요.
        /// </summary>
        public P2PReceiverItem RegisterReceiveFile(
            string serverIp,
            int serverPort,
            string peerId,
            string peerName,
            string chId,
            string msgId,
            string downloadFolder,
            string fileName = null,
            long fileSize = 0,
            DateTime? expireTimeUtc = null)
        {
            TryRegisterReceiveFile(
                serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder,
                out P2PReceiverItem item, out _, fileName, fileSize, expireTimeUtc);
            return item;
        }

        /// <summary>
        /// [1단계: 안전한 수신 파일 등록]
        /// 성공 여부(bool)와 실패/중복 사유(errorMessage)를 함께 반환합니다. (다운로드는 아직 시작하지 않음)
        /// </summary>
        public bool TryRegisterReceiveFile(
            string serverIp,
            int serverPort,
            string peerId,
            string peerName,
            string chId,
            string msgId,
            string downloadFolder,
            out P2PReceiverItem registeredItem,
            out string errorMessage,
            string fileName = null,
            long fileSize = 0,
            DateTime? expireTimeUtc = null)
        {
            registeredItem = null;
            errorMessage = null;

            if (string.IsNullOrWhiteSpace(serverIp)) serverIp = "127.0.0.1";
            if (string.IsNullOrWhiteSpace(peerId)) peerId = "EMP_001";
            if (string.IsNullOrWhiteSpace(peerName)) peerName = "홍길동";
            if (string.IsNullOrWhiteSpace(chId)) chId = "DEFAULT_CH";
            if (string.IsNullOrWhiteSpace(downloadFolder))
                downloadFolder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");

            if (!ValidateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out errorMessage))
            {
                return false;
            }

            string normFolder = P2PFileWatchManager.NormalizePath(downloadFolder);
            string cleanChId = chId.Trim();
            string cleanMsgId = msgId.Trim();
            string taskKey = $"{cleanChId}_{cleanMsgId}";

            string inheritedSavedPath = null;
            string inheritedPartPath = null;
            string inheritedFileName = !string.IsNullOrWhiteSpace(fileName) ? fileName.Trim() : null;

            if (_receiverMap.TryGetValue(taskKey, out var existing))
            {
                existing.RefreshStatus();

                // 이미 등록되어 대기(Ready) 중이거나 활성 진행 중인 동일 항목이면 중복 등록 무시
                bool isStillOpen =
                    existing.Status == TransferStatus.Ready ||
                    existing.Status == TransferStatus.WaitingQueue ||
                    existing.Status == TransferStatus.Transferring ||
                    existing.Status == TransferStatus.Paused ||
                    existing.Status == TransferStatus.PausedBySender ||
                    existing.Status == TransferStatus.Merging;

                if (isStillOpen && string.Equals(existing.DownloadFolder, normFolder, StringComparison.OrdinalIgnoreCase))
                {
                    registeredItem = existing;
                    errorMessage = $"이미 동일한 수신 항목(chID:'{cleanChId}', msgID:'{cleanMsgId}', 폴더:'{normFolder}')이 등록되어 있어 중복 등록을 건너뜁니다. (현재 상태:{existing.Status})";
                    Log("[중복 수신 등록 무시] " + errorMessage);
                    return false;
                }

                // 이전 비활성 세션 정리
                try { existing.Cts?.Cancel(); } catch { }
                try { existing.Client?.Close(); } catch { }

                if (existing.Status != TransferStatus.Completed && existing.Status != TransferStatus.Cancelled &&
                    !string.IsNullOrEmpty(existing.PartFilePath) && File.Exists(existing.PartFilePath))
                {
                    inheritedSavedPath = existing.SavedFilePath;
                    inheritedPartPath = existing.PartFilePath;
                    if (string.IsNullOrEmpty(inheritedFileName))
                    {
                        inheritedFileName = existing.FileName;
                    }
                }
            }

            const int defaultChunkSize = 64 * 1024;
            int totalChunks = fileSize > 0 ? Math.Max(1, (int)((fileSize + defaultChunkSize - 1) / defaultChunkSize)) : 0;
            int preSavedChunks = 0;

            if (!string.IsNullOrEmpty(inheritedFileName) && fileSize > 0)
            {
                var partial = CheckPartialFileProgress(normFolder, inheritedFileName, fileSize, defaultChunkSize);
                if (partial.HasPartialFile)
                {
                    preSavedChunks = partial.SavedChunkCount;
                    inheritedPartPath = partial.PartFilePath;
                    inheritedSavedPath = partial.FinalFilePath;
                }
            }

            var newItem = new P2PReceiverItem
            {
                TaskKey = taskKey,
                ServerIp = serverIp.Trim(),
                ServerPort = serverPort,
                PeerId = peerId.Trim(),
                PeerName = peerName.Trim(),
                ChId = cleanChId,
                MsgId = cleanMsgId,
                DownloadFolder = normFolder,
                FileName = inheritedFileName,
                FileSize = fileSize,
                CurrentChunkIndex = preSavedChunks,
                TotalChunks = totalChunks,
                SavedFilePath = inheritedSavedPath,
                PartFilePath = inheritedPartPath,
                Status = TransferStatus.Ready,
                StartedTime = DateTime.Now,
                ExpireTimeUtc = expireTimeUtc ?? DateTime.UtcNow.Add(ValidDuration)
            };

            _receiverMap[taskKey] = newItem;
            registeredItem = newItem;

            string fileDesc = !string.IsNullOrEmpty(newItem.FileName) ? $" 파일명:'{newItem.FileName}'," : "";
            Log($"[수신 파일 등록 완료] 사번:{newItem.PeerId}({newItem.PeerName}), chID:'{newItem.ChId}', msgID:'{newItem.MsgId}',{fileDesc} 상태:Ready, 유효시간:{newItem.RemainingValidTimeText} (총 관리 목록:{_receiverMap.Count}개)");
            RaiseProgress(newItem, defaultChunkSize, TransferStatus.Ready, "수신 파일 등록됨 (다운로드 시작 대기)", null);
            return true;
        }

        /// <summary>
        /// [2단계: 등록된 수신 파일 다운로드 시작]
        /// RegisterReceiveFile()로 미리 등록해 둔 (chId, msgId) 파일의 P2P 다운로드를 백그라운드에서 시작합니다.
        /// downloadFolder를 지정하면 시작 전 저장 폴더를 변경할 수 있습니다.
        /// </summary>
        public Task<P2PReceiverItem> StartDownloadAsync(string chId, string msgId, string downloadFolder = null)
        {
            if (string.IsNullOrWhiteSpace(chId)) chId = "DEFAULT_CH";
            if (string.IsNullOrWhiteSpace(msgId))
            {
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, null, null, "다운로드를 시작할 파일ID(msgID)가 비어 있습니다.");
                return Task.FromResult<P2PReceiverItem>(null);
            }

            string taskKey = $"{chId.Trim()}_{msgId.Trim()}";
            if (!_receiverMap.TryGetValue(taskKey, out var item))
            {
                string unregMsg = $"수신 목록에 등록되지 않은 파일(chID:'{chId.Trim()}', msgID:'{msgId.Trim()}')입니다. 먼저 RegisterReceiveFile()을 호출해 파일을 등록해주세요.";
                RaiseError(P2PErrorCode.UnregisteredFileRequested, chId, msgId, null, null, unregMsg);
                return Task.FromResult<P2PReceiverItem>(null);
            }

            if (!string.IsNullOrWhiteSpace(downloadFolder))
            {
                if (downloadFolder.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
                {
                    RaiseError(P2PErrorCode.InvalidParameter, item.ChId, item.MsgId, item.PeerId, item.PeerName,
                        $"다운로드 폴더 경로에 허용되지 않는 문자가 포함되어 있습니다: '{downloadFolder}'");
                    return Task.FromResult<P2PReceiverItem>(null);
                }
                item.DownloadFolder = P2PFileWatchManager.NormalizePath(downloadFolder);
            }

            return StartRegisteredItemAsync(item);
        }

        /// <summary>
        /// [편의 오버로드: 등록 + 즉시 다운로드 시작]
        /// 아직 등록되지 않은 파일이면 RegisterReceiveFile()로 등록한 뒤 바로 다운로드를 시작합니다.
        /// </summary>
        public Task<P2PReceiverItem> StartDownloadAsync(string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder)
        {
            if (string.IsNullOrWhiteSpace(serverIp)) serverIp = "127.0.0.1";
            if (string.IsNullOrWhiteSpace(peerId)) peerId = "EMP_001";
            if (string.IsNullOrWhiteSpace(peerName)) peerName = "홍길동";
            if (string.IsNullOrWhiteSpace(chId)) chId = "DEFAULT_CH";
            if (string.IsNullOrWhiteSpace(downloadFolder))
                downloadFolder = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");

            if (!ValidateConnectionParameters(serverIp, serverPort, peerId, peerName, chId, msgId, downloadFolder, out _))
            {
                return Task.FromResult<P2PReceiverItem>(null);
            }

            string normFolder = P2PFileWatchManager.NormalizePath(downloadFolder);
            string taskKey = $"{chId.Trim()}_{msgId.Trim()}";

            if (_receiverMap.TryGetValue(taskKey, out var existing))
            {
                existing.RefreshStatus();
                bool canUpdateTarget =
                    existing.Status == TransferStatus.Ready ||
                    existing.Status == TransferStatus.Disconnected ||
                    existing.Status == TransferStatus.Error ||
                    existing.Status == TransferStatus.Cancelled ||
                    (existing.Status == TransferStatus.Completed && !existing.IsExpired);

                if (canUpdateTarget && !existing.IsExpired)
                {
                    existing.ServerIp = serverIp.Trim();
                    existing.ServerPort = serverPort;
                    existing.PeerId = peerId.Trim();
                    existing.PeerName = peerName.Trim();
                    existing.DownloadFolder = normFolder;
                }

                return StartRegisteredItemAsync(existing);
            }

            var registered = RegisterReceiveFile(serverIp, serverPort, peerId, peerName, chId, msgId, normFolder);
            if (registered == null)
                return Task.FromResult<P2PReceiverItem>(null);

            return StartRegisteredItemAsync(registered);
        }

        private Task<P2PReceiverItem> StartRegisteredItemAsync(P2PReceiverItem item)
        {
            item.RefreshStatus();

            // 0) 현재 다운로드 중(Transferring/Merging)이거나 대기열인 경우 -> 유효시간 만료 여부와 무관하게 진행 유지 및 중복 차단
            if (item.Status == TransferStatus.WaitingQueue || item.Status == TransferStatus.Transferring || item.Status == TransferStatus.Merging)
            {
                Log($"[중복 수신 무시] 이미 동일한 항목(chID:'{item.ChId}', msgID:'{item.MsgId}')이 현재 수신 진행 중입니다. ({item.ProgressPercentage:0.0}%)");
                return Task.FromResult(item);
            }

            // 1) 유효시간 만료(Expired)된 항목은 신규 다운로드/이어받기 차단!
            if (item.Status == TransferStatus.Expired || item.IsExpired)
            {
                item.Status = TransferStatus.Expired;
                string expMsg = $"유효시간이 만료된 파일(chID:'{item.ChId}', msgID:'{item.MsgId}')은 다운로드 또는 이어받기를 할 수 없습니다.";
                item.LastErrorCode = P2PErrorCode.FileExpired;
                item.LastErrorMessage = expMsg;
                RaiseError(P2PErrorCode.FileExpired, item.ChId, item.MsgId, item.PeerId, item.PeerName, expMsg);
                RaiseProgress(item, 64 * 1024, TransferStatus.Expired, expMsg, null, P2PErrorCode.FileExpired);
                return Task.FromResult(item);
            }

            // 2) 송신자가 일시정지(PausedBySender)한 상태 -> 수신자가 임의로 재개 불가
            if (item.IsPausedBySender || item.Status == TransferStatus.PausedBySender)
            {
                Log($"[재개 대기] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 는 송신자에 의해 일시정지된 상태입니다. 송신자가 전송을 재개할 때까지 기다려주세요.");
                return Task.FromResult(item);
            }

            // 3) 수신자 본인이 일시정지(Paused)한 상태에서 '다운로드 시작'을 다시 누른 경우 -> 기존 스레드를 그대로 깨움
            if (item.IsPaused || item.Status == TransferStatus.Paused)
            {
                if (item.Stream != null && item.Client != null && item.Client.Connected && !IsSocketDisconnected(item.Client))
                {
                    item.IsPaused = false;
                    item.Status = TransferStatus.Transferring;
                    _ = SendControlAsync(item, P2PCommand.Resume, item.CurrentChunkIndex);
                    Log($"[수신 재개] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 일시정지 해제 -> {item.ProgressPercentage:0.0}% ({item.CurrentChunkIndex}/{item.TotalChunks} 패킷)부터 이어받기 재개");
                    RaiseProgress(item, 64 * 1024, TransferStatus.Transferring, "전송 재개됨", null);
                    return Task.FromResult(item);
                }
            }

            // 4) 완료/취소 후 재다운로드인 경우 기존 완료 경로를 비워 (1) 자동 이름 변경이 동작하도록 처리
            if (item.Status == TransferStatus.Completed || item.Status == TransferStatus.Cancelled)
            {
                item.PartFilePath = null;
                item.SavedFilePath = null;
                item.CurrentChunkIndex = 0;
            }

            // 이전 세션 정리 후 새 백그라운드 다운로드 세션 시작
            try { item.Cts?.Cancel(); } catch { }
            try { item.Client?.Close(); } catch { }

            item.IsCancelled = false;
            item.IsPaused = false;
            item.IsPausedBySender = false;
            item.IsTerminatedByControl = false;
            item.LastErrorCode = P2PErrorCode.None;
            item.LastErrorMessage = null;
            item.Status = TransferStatus.WaitingQueue;
            item.Cts = new CancellationTokenSource();

            Log($"[다운로드 시작 요청] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' -> 서버({item.ServerIp}:{item.ServerPort})");

            // 백그라운드 스레드에서 비동기 다운로드 시작 (UI 블로킹 없음)
            _ = Task.Run(() => RunDownloadSessionAsync(item, item.DownloadFolder));
            return Task.FromResult(item);
        }

        private bool ValidateConnectionParameters(string serverIp, int serverPort, string peerId, string peerName, string chId, string msgId, string downloadFolder, out string errorMsg)
        {
            errorMsg = null;

            if (string.IsNullOrWhiteSpace(msgId))
            {
                errorMsg = "요청할 파일ID(msgID)가 입력되지 않았습니다. 파일ID(msgID)를 입력해주세요.";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
                return false;
            }

            if (serverPort <= 0 || serverPort > 65535)
            {
                errorMsg = $"잘못된 서버 포트 번호({serverPort})입니다. 포트 번호는 1 ~ 65535 사이여야 합니다.";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
                return false;
            }

            string trimmedIp = (serverIp ?? "").Trim();
            if (!trimmedIp.Equals("localhost", StringComparison.OrdinalIgnoreCase) && !IPAddress.TryParse(trimmedIp, out _))
            {
                errorMsg = $"잘못된 서버 IP 주소 형식('{serverIp}')입니다. 올바른 IP 주소(예: 127.0.0.1 또는 192.168.x.x)를 입력해주세요.";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
                return false;
            }

            if (!string.IsNullOrWhiteSpace(downloadFolder) && downloadFolder.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
            {
                errorMsg = $"다운로드 폴더 경로에 허용되지 않는 문자가 포함되어 있습니다: '{downloadFolder}'";
                RaiseError(P2PErrorCode.InvalidParameter, chId, msgId, peerId, peerName, errorMsg);
                return false;
            }

            return true;
        }

        /// <summary>
        /// 리스트에서 특정 채널ID(chId), 파일ID(msgId), 사번(peerId)의 다운로드를 일시정지(Pause)합니다.
        /// (단, 이미 유효시간이 만료되어 진행 중인 다운로드는 일시정지가 차단됩니다.)
        /// </summary>
        public void PauseDownload(string chId = null, string msgId = null, string peerId = null)
        {
            foreach (var item in _receiverMap.Values)
            {
                if ((string.IsNullOrEmpty(chId) || item.ChId == chId) &&
                    (string.IsNullOrEmpty(msgId) || item.MsgId == msgId) &&
                    (string.IsNullOrEmpty(peerId) || item.PeerId == peerId))
                {
                    if (item.Status == TransferStatus.PausedBySender || item.IsPausedBySender)
                    {
                        Log($"[일시정지 안내] chID:'{item.ChId}', msgID:'{item.MsgId}' 는 이미 송신자에 의해 일시정지된 상태입니다.");
                        continue;
                    }

                    if (item.Status == TransferStatus.Transferring)
                    {
                        // 유효시간이 만료되어 진행 중인 다운로드는 일시정지 차단! (계속 진행만 허용)
                        if (item.IsExpired)
                        {
                            string expMsg = $"유효시간이 만료된 파일('{item.FileName ?? item.MsgId}')은 일시정지할 수 없습니다. (진행 중인 다운로드는 완료까지 계속 진행됩니다)";
                            RaiseError(P2PErrorCode.FileExpired, item.ChId, item.MsgId, item.PeerId, item.PeerName, expMsg);
                            continue;
                        }

                        item.IsPaused = true;
                        item.Status = TransferStatus.Paused;
                        _ = SendControlAsync(item, P2PCommand.Pause, item.CurrentChunkIndex);
                        Log($"[일시정지] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' (패킷 {item.CurrentChunkIndex}/{item.TotalChunks}, {item.ProgressPercentage:0.0}% 저장됨)");
                        RaiseProgress(item, 64 * 1024, TransferStatus.Paused, "일시정지됨", null);
                    }
                    else if (item.Status == TransferStatus.Expired || item.IsExpired)
                    {
                        RaiseError(P2PErrorCode.FileExpired, item.ChId, item.MsgId, item.PeerId, item.PeerName,
                            $"유효시간이 만료된 파일(chID:'{item.ChId}', msgID:'{item.MsgId}')은 일시정지할 수 없습니다.");
                    }
                }
            }
        }

        /// <summary>
        /// 리스트에서 일시정지된 다운로드를 재개(Resume)합니다.
        /// (단, 유효시간이 만료되었거나 송신자에 의해 일시정지된 상태에서는 재개가 차단됩니다.)
        /// </summary>
        public void ResumeDownload(string chId = null, string msgId = null, string peerId = null)
        {
            foreach (var item in _receiverMap.Values)
            {
                if ((string.IsNullOrEmpty(chId) || item.ChId == chId) &&
                    (string.IsNullOrEmpty(msgId) || item.MsgId == msgId) &&
                    (string.IsNullOrEmpty(peerId) || item.PeerId == peerId))
                {
                    if (item.IsPausedBySender || item.Status == TransferStatus.PausedBySender)
                    {
                        Log($"[재개 불가] chID:'{item.ChId}', msgID:'{item.MsgId}' 는 송신자에 의해 일시정지된 상태입니다. 송신자가 재개하면 자동으로 이어받기가 시작됩니다.");
                        continue;
                    }

                    if (!item.IsPaused && item.Status != TransferStatus.Paused)
                    {
                        if (!string.IsNullOrEmpty(msgId) && (item.Status == TransferStatus.Expired || item.IsExpired))
                        {
                            string expMsg = $"유효시간이 만료된 파일('{item.FileName ?? item.MsgId}')은 이어받기(재개)를 할 수 없습니다.";
                            item.Status = TransferStatus.Expired;
                            item.LastErrorCode = P2PErrorCode.FileExpired;
                            item.LastErrorMessage = expMsg;
                            RaiseError(P2PErrorCode.FileExpired, item.ChId, item.MsgId, item.PeerId, item.PeerName, expMsg);
                        }
                        continue;
                    }

                    // 일시정지 중에 유효시간이 만료된 경우 이어받기(재개) 차단!
                    if (item.IsExpired)
                    {
                        item.IsPaused = false;
                        item.IsTerminatedByControl = true;
                        item.Status = TransferStatus.Expired;
                        string expMsg = $"유효시간이 만료되어 일시정지된 파일('{item.FileName ?? item.MsgId}')을 이어서 받을 수 없습니다.";
                        item.LastErrorCode = P2PErrorCode.FileExpired;
                        item.LastErrorMessage = expMsg;
                        RaiseError(P2PErrorCode.FileExpired, item.ChId, item.MsgId, item.PeerId, item.PeerName, expMsg);
                        RaiseProgress(item, 64 * 1024, TransferStatus.Expired, expMsg, null, P2PErrorCode.FileExpired);
                        try { item.Cts?.Cancel(); } catch { }
                        continue;
                    }

                    // 일시정지 중에 송신자 연결이 끊어졌는지 확인
                    if (item.Client == null || !item.Client.Connected || IsSocketDisconnected(item.Client))
                    {
                        item.IsPaused = false;
                        item.IsTerminatedByControl = true;
                        item.Status = TransferStatus.Disconnected;
                        string discMsg = $"송신자와의 연결이 끊어진 상태입니다. ({item.ProgressPercentage:0.0}% 보관됨 - '수신 시작'으로 재접속 이어받기 가능)";
                        item.LastErrorCode = P2PErrorCode.NetworkDisconnected;
                        item.LastErrorMessage = discMsg;
                        RaiseError(P2PErrorCode.NetworkDisconnected, item.ChId, item.MsgId, item.PeerId, item.PeerName, discMsg);
                        RaiseProgress(item, 64 * 1024, TransferStatus.Disconnected, discMsg, null, P2PErrorCode.NetworkDisconnected);
                        try { item.Cts?.Cancel(); } catch { }
                        continue;
                    }

                    item.IsPaused = false;
                    item.Status = TransferStatus.Transferring;
                    _ = SendControlAsync(item, P2PCommand.Resume, item.CurrentChunkIndex);
                    Log($"[재개 요청] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' (패킷 {item.CurrentChunkIndex}번, {item.ProgressPercentage:0.0}%부터 재개)");
                    RaiseProgress(item, 64 * 1024, TransferStatus.Transferring, "전송 재개됨", null);
                }
            }
        }

        /// <summary>
        /// 리스트에서 특정 채널ID(chId), 파일ID(msgId), 사번(peerId)의 다운로드를 취소(Cancel)합니다.
        /// </summary>
        public void CancelDownload(string chId = null, string msgId = null, string peerId = null)
        {
            foreach (var item in _receiverMap.Values)
            {
                if ((string.IsNullOrEmpty(chId) || item.ChId == chId) &&
                    (string.IsNullOrEmpty(msgId) || item.MsgId == msgId) &&
                    (string.IsNullOrEmpty(peerId) || item.PeerId == peerId) &&
                    (item.Status == TransferStatus.Ready ||
                     item.Status == TransferStatus.WaitingQueue ||
                     item.Status == TransferStatus.Transferring ||
                     item.Status == TransferStatus.Paused ||
                     item.Status == TransferStatus.PausedBySender))
                {
                    bool wasReadyOnly = (item.Status == TransferStatus.Ready);
                    item.IsCancelled = true;
                    item.IsPaused = false;
                    item.IsPausedBySender = false;
                    item.Status = TransferStatus.Cancelled;
                    if (!wasReadyOnly)
                    {
                        try
                        {
                            SendControlAsync(item, P2PCommand.Cancel, item.CurrentChunkIndex).Wait(100);
                        }
                        catch { }
                        try { item.Cts?.Cancel(); } catch { }
                    }
                    else
                    {
                        RaiseProgress(item, 64 * 1024, TransferStatus.Cancelled, "취소됨", null);
                    }
                    Log($"[수신 취소 요청] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 취소 처리됨.");
                }
            }
        }

        private static bool IsSocketDisconnected(TcpClient client)
        {
            try
            {
                if (client == null || client.Client == null || !client.Connected)
                    return true;
                return client.Client.Poll(0, SelectMode.SelectRead) && client.Available == 0;
            }
            catch
            {
                return true;
            }
        }

        private async Task ConnectWithTimeoutAsync(TcpClient client, string host, int port, int timeoutMs)
        {
            var connectTask = client.ConnectAsync(host, port);
            var delayTask = Task.Delay(timeoutMs);
            var completed = await Task.WhenAny(connectTask, delayTask).ConfigureAwait(false);
            if (completed != connectTask)
            {
                try { client.Close(); } catch { }
                throw new TimeoutException($"서버({host}:{port}) 접속 응답 시간이 초과되었습니다({timeoutMs / 1000.0:0.#}초). 서버가 켜져 있는지 및 IP/포트를 확인해주세요.");
            }
            await connectTask.ConfigureAwait(false); // 연결 중 발생한 SocketException 전파
        }

        private void ParseServerErrorAndNotify(string rawServerError, string chId, string msgId, string peerId, string peerName, out P2PErrorCode errorCode, out string userFriendlyMessage)
        {
            if (string.IsNullOrEmpty(rawServerError))
            {
                errorCode = P2PErrorCode.ProtocolError;
                userFriendlyMessage = "서버에서 알 수 없는 오류를 반환했습니다.";
            }
            else if (rawServerError.StartsWith("UNREGISTERED:"))
            {
                errorCode = P2PErrorCode.UnregisteredFileRequested;
                userFriendlyMessage = rawServerError.Substring("UNREGISTERED:".Length);
            }
            else if (rawServerError.StartsWith("EXPIRED:"))
            {
                errorCode = P2PErrorCode.FileExpired;
                userFriendlyMessage = rawServerError.Substring("EXPIRED:".Length);
            }
            else if (rawServerError.StartsWith("FILE_MISSING:"))
            {
                errorCode = P2PErrorCode.SourceFileNotFound;
                userFriendlyMessage = rawServerError.Substring("FILE_MISSING:".Length);
            }
            else if (rawServerError.StartsWith("SERVER_STOPPED:"))
            {
                errorCode = P2PErrorCode.NetworkDisconnected;
                userFriendlyMessage = rawServerError.Substring("SERVER_STOPPED:".Length);
            }
            else
            {
                errorCode = P2PErrorCode.ProtocolError;
                userFriendlyMessage = rawServerError;
            }

            RaiseError(errorCode, chId, msgId, peerId, peerName, userFriendlyMessage);
        }

        private async Task RunDownloadSessionAsync(P2PReceiverItem item, string savePathOrFolder)
        {
            CancellationToken ct = item.Cts.Token;
            string partFilePath = null;
            int chunkSize = 64 * 1024;

            using (var client = new TcpClient())
            {
                item.Client = client;
                client.NoDelay = true;
                try
                {
                    Log($"[연결 시도] 서버({item.ServerIp}:{item.ServerPort}) 접속 중... (사번:{item.PeerId}, 이름:{item.PeerName}, chID:{item.ChId}, msgID:{item.MsgId})");

                    try
                    {
                        await ConnectWithTimeoutAsync(client, item.ServerIp, item.ServerPort, ConnectTimeoutMs).ConfigureAwait(false);
                    }
                    catch (Exception connEx)
                    {
                        string connErrMsg = $"송신자 서버({item.ServerIp}:{item.ServerPort})에 네트워크 접속을 할 수 없습니다. 서버가 시작(포트 오픈)되었는지, IP 주소와 포트 번호가 맞는지 확인해주세요. ({connEx.Message})";
                        item.Status = TransferStatus.Error;
                        item.LastErrorCode = P2PErrorCode.ConnectionFailed;
                        item.LastErrorMessage = connErrMsg;
                        RaiseError(P2PErrorCode.ConnectionFailed, item.ChId, item.MsgId, item.PeerId, item.PeerName, connErrMsg, connEx);
                        RaiseProgress(item, chunkSize, TransferStatus.Error, connErrMsg, null, P2PErrorCode.ConnectionFailed);
                        return;
                    }

                    NetworkStream stream = client.GetStream();
                    item.Stream = stream;

                    // 0. ECDH 일회용 키 교환 -> 이후 사용자 이름, 파일명, 64KB 파일 데이터 모두 자동 AES-256 + HMAC-128 암호화!
                    using (var crypto = await P2PCryptoSession.CreateAsClientAsync(stream, ct).ConfigureAwait(false))
                    {
                        item.Crypto = crypto;

                        // 1. Handshake 전송: peerID(사번), peerName(이름), chID(채널ID), msgID(파일ID) 전송 (자동 AES-256 암호화)
                        var hsReq = new HandshakeRequest
                        {
                            PeerId = item.PeerId,
                            PeerName = item.PeerName,
                            ChId = item.ChId,
                            MsgId = item.MsgId
                        };
                        await item.WriteLock.WaitAsync(ct).ConfigureAwait(false);
                        try
                        {
                            await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, P2PCommand.Handshake, 0, FrameStreamHelper.SerializeJson(hsReq), ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            item.WriteLock.Release();
                        }

                        // 2. 서버로부터 파일 메타데이터(HandshakeAck) 또는 Error 수신 (자동 복호화 + HMAC 검증)
                        P2PFrame ackFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                        if (ackFrame == null)
                            throw new IOException("서버로부터 초기 응답(HandshakeAck)을 받지 못하고 연결이 종료되었습니다.");

                        if (ackFrame.Command == P2PCommand.Cancel)
                        {
                            string cancelText = string.IsNullOrWhiteSpace(ackFrame.GetPayloadText())
                                ? "송신자에 의해 전송이 취소된 파일입니다."
                                : ackFrame.GetPayloadText();
                            item.IsCancelled = true;
                            item.Status = TransferStatus.Cancelled;
                            Log($"[송신 취소 응답] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' - {cancelText}");
                            RaiseProgress(item, chunkSize, TransferStatus.Cancelled, cancelText, null);
                            return;
                        }

                        if (ackFrame.Command == P2PCommand.Error)
                        {
                            ParseServerErrorAndNotify(ackFrame.GetPayloadText(), item.ChId, item.MsgId, item.PeerId, item.PeerName,
                                out P2PErrorCode errCode, out string friendlyErrMsg);

                            item.LastErrorCode = errCode;
                            item.LastErrorMessage = friendlyErrMsg;
                            item.Status = errCode == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error;
                            if (errCode == P2PErrorCode.FileExpired) item.ExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);

                            RaiseProgress(item, chunkSize, item.Status, friendlyErrMsg, null, errCode);
                            return;
                        }

                        if (ackFrame.Command != P2PCommand.HandshakeAck)
                        {
                            string protoErr = $"예상치 못한 서버 프로토콜 응답({ackFrame.Command})입니다.";
                            item.Status = TransferStatus.Error;
                            RaiseError(P2PErrorCode.ProtocolError, item.ChId, item.MsgId, item.PeerId, item.PeerName, protoErr);
                            RaiseProgress(item, chunkSize, TransferStatus.Error, protoErr, null, P2PErrorCode.ProtocolError);
                            return;
                        }

                        var fileMeta = FrameStreamHelper.DeserializeJson<HandshakeResponse>(ackFrame.GetPayloadText());
                        if (fileMeta == null) return;

                        item.FileSize = fileMeta.FileSize;
                        item.TotalChunks = fileMeta.TotalChunks;
                        if (fileMeta.ExpireUtcTicks > 0)
                        {
                            item.ExpireTimeUtc = new DateTime(fileMeta.ExpireUtcTicks, DateTimeKind.Utc);
                        }
                        if (fileMeta.IsPausedBySender)
                        {
                            item.IsPausedBySender = true;
                            item.Status = TransferStatus.PausedBySender;
                        }
                        chunkSize = fileMeta.ChunkSize > 0 ? fileMeta.ChunkSize : 64 * 1024;

                        // savePathOrFolder에서 상위 폴더와 파일명 분리
                        SplitDirectoryAndFileName(savePathOrFolder, fileMeta.FileName, out string targetDir, out string desiredFileName);

                        try
                        {
                            if (!Directory.Exists(targetDir))
                            {
                                Directory.CreateDirectory(targetDir);
                            }
                        }
                        catch (Exception dirEx)
                        {
                            string errMsg = $"저장 폴더('{targetDir}')를 생성하거나 접근할 수 없습니다: {dirEx.Message}";
                            item.Status = TransferStatus.Error;
                            item.LastErrorCode = P2PErrorCode.DiskAccessError;
                            item.LastErrorMessage = errMsg;
                            RaiseError(P2PErrorCode.DiskAccessError, item.ChId, item.MsgId, item.PeerId, item.PeerName, errMsg, dirEx);
                            RaiseProgress(item, chunkSize, TransferStatus.Error, errMsg, null, P2PErrorCode.DiskAccessError);
                            return;
                        }

                        string accidentalDirPath = Path.Combine(targetDir, desiredFileName);
                        if (Directory.Exists(accidentalDirPath))
                        {
                            try { Directory.Delete(accidentalDirPath, true); } catch { }
                        }

                        string targetFileName;
                        if (!string.IsNullOrEmpty(item.PartFilePath) && File.Exists(item.PartFilePath) && !string.IsNullOrEmpty(item.FileName))
                        {
                            targetFileName = item.FileName;
                        }
                        else
                        {
                            targetFileName = ResolveTargetFileName(targetDir, desiredFileName, item.TaskKey);
                        }

                        item.FileName = targetFileName;
                        item.DownloadFolder = targetDir;

                        string finalFilePath = Path.Combine(targetDir, targetFileName);
                        partFilePath = finalFilePath + ".part";
                        item.PartFilePath = partFilePath;
                        item.SavedFilePath = finalFilePath;
                        item.IsMissingNotified = false;

                        var partialInfo = CheckPartialFileProgress(targetDir, targetFileName, item.FileSize, chunkSize);
                        int startChunk = partialInfo.HasPartialFile ? partialInfo.SavedChunkCount : 0;
                        item.CurrentChunkIndex = startChunk;

                        if (partialInfo.HasPartialFile && startChunk > 0)
                        {
                            Log($"[이어받기 감지] '{targetFileName}' 기존에 받다 중지된 파일이 있습니다! (기존 수신률: {partialInfo.SavedPercentage:0.0}%, {startChunk}/{item.TotalChunks} 패킷 완료 -> {startChunk + 1}번째 패킷부터 이어받기)");
                        }
                        else
                        {
                            string renameNote = !string.Equals(targetFileName, desiredFileName, StringComparison.OrdinalIgnoreCase)
                                ? $" (동일 파일 존재로 이름 변경: '{desiredFileName}' -> '{targetFileName}')"
                                : "";
                            Log($"[파일 확인 (ECDH+AES256)] chID:'{item.ChId}', msgID:'{item.MsgId}' -> 저장경로:'{finalFilePath}'{renameNote}, 크기:{P2PSenderNode.FormatBytes(item.FileSize)}, 총 {item.TotalChunks}패킷 (유효시간:{item.RemainingValidTimeText})");
                        }

                        // 3. 대기열(WaitQueue) 또는 시작 승인(QueueReady) 수신 대기
                        while (true)
                        {
                            P2PFrame qFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                            if (qFrame == null)
                                throw new IOException("대기열 대기 중 송신자 서버와의 연결이 끊어졌습니다.");

                            if (qFrame.Command == P2PCommand.WaitQueue)
                            {
                                item.Status = TransferStatus.WaitingQueue;
                                Log($"[수신 대기중] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) - 서버 동시 전송 제한 대기열 대기 중...");
                                RaiseProgress(item, chunkSize, TransferStatus.WaitingQueue, "동시 전송 제한 대기 중", null);
                                continue;
                            }
                            else if (qFrame.Command == P2PCommand.QueueReady)
                            {
                                item.Status = item.IsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Transferring;
                                Log($"[수신 시작] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) 스트리밍 수신을 시작합니다. (시작 진행률:{item.ProgressPercentage:0.0}%)");
                                RaiseProgress(item, chunkSize, item.Status, item.IsPausedBySender ? "송신자에 의해 일시정지됨" : $"수신 시작 ({startChunk}/{item.TotalChunks})", null);
                                break;
                            }
                            else if (qFrame.Command == P2PCommand.Pause)
                            {
                                item.IsPausedBySender = true;
                                item.Status = TransferStatus.PausedBySender;
                                Log($"[송신자 일시정지] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) - 송신자가 전송을 일시정지했습니다.");
                                RaiseProgress(item, chunkSize, TransferStatus.PausedBySender, "송신자에 의해 일시정지됨", null);
                                continue;
                            }
                            else if (qFrame.Command == P2PCommand.Resume)
                            {
                                item.IsPausedBySender = false;
                                item.Status = TransferStatus.WaitingQueue;
                                Log($"[송신자 전송 재개] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) - 송신자가 일시정지를 해제했습니다.");
                                RaiseProgress(item, chunkSize, TransferStatus.WaitingQueue, "송신자 일시정지 해제 (대기열 확인 중)", null);
                                continue;
                            }
                            else if (qFrame.Command == P2PCommand.Cancel)
                            {
                                item.IsCancelled = true;
                                throw new OperationCanceledException("송신자 서버에 의해 전송이 취소되었습니다.");
                            }
                            else if (qFrame.Command == P2PCommand.Error)
                            {
                                ParseServerErrorAndNotify(qFrame.GetPayloadText(), item.ChId, item.MsgId, item.PeerId, item.PeerName, out P2PErrorCode ec, out string em);
                                item.LastErrorCode = ec;
                                item.LastErrorMessage = em;
                                item.Status = ec == P2PErrorCode.NetworkDisconnected
                                    ? TransferStatus.Disconnected
                                    : (ec == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error);
                                if (ec == P2PErrorCode.FileExpired) item.ExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);
                                RaiseProgress(item, chunkSize, item.Status, em, null, ec);
                                return;
                            }
                        }

                        // 4. 시작 패킷 번호(startChunk)를 최초 1회만 요청하고, 이후에는 수신 전용 루프에서 연속 스트리밍 수신!
                        client.ReceiveBufferSize = 256 * 1024;
                        if (startChunk < item.TotalChunks)
                        {
                            await SendControlAsync(item, P2PCommand.RequestChunk, startChunk).ConfigureAwait(false);
                        }

                        using (var partFs = new FileStream(partFilePath, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite, 64 * 1024, useAsync: true))
                        {
                            long resumeOffset = Math.Min(item.FileSize, (long)startChunk * chunkSize);
                            partFs.SetLength(resumeOffset);
                            partFs.Seek(resumeOffset, SeekOrigin.Begin);

                            for (int chunkIdx = startChunk; chunkIdx < item.TotalChunks; chunkIdx++)
                            {
                                ct.ThrowIfCancellationRequested();
                                if (item.IsCancelled)
                                    throw new OperationCanceledException();

                                // 송신자로부터 연속 스트리밍되는 DataChunk 및 제어 명령(송신자 일시정지/재개/취소/오류)을 즉시 수신
                                // (일시정지 상태에서도 ReadFrameAsync가 살아 있으므로 송신자 일시정지, 서버 중지, 연결 끊김을 지연 없이 즉시 감지!)
                                P2PFrame dataFrame = null;
                                while (true)
                                {
                                    dataFrame = await FrameStreamHelper.ReadFrameAsync(stream, crypto, ct).ConfigureAwait(false);
                                    if (dataFrame == null)
                                        throw new IOException("송신자 서버와의 네트워크 연결이 끊어졌습니다.");

                                    if (dataFrame.Command == P2PCommand.DataChunk)
                                    {
                                        break;
                                    }
                                    else if (dataFrame.Command == P2PCommand.Pause)
                                    {
                                        item.IsPausedBySender = true;
                                        item.Status = TransferStatus.PausedBySender;
                                        await partFs.FlushAsync(ct).ConfigureAwait(false);
                                        Log($"[송신자 일시정지] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) - 송신자에 의해 일시정지됨 (패킷 {item.CurrentChunkIndex}/{item.TotalChunks}, {item.ProgressPercentage:0.0}%)");
                                        RaiseProgress(item, chunkSize, TransferStatus.PausedBySender, "송신자에 의해 일시정지됨", null);
                                        continue;
                                    }
                                    else if (dataFrame.Command == P2PCommand.Resume)
                                    {
                                        item.IsPausedBySender = false;
                                        TransferStatus nextStatus = item.IsPaused ? TransferStatus.Paused : TransferStatus.Transferring;
                                        string nextMsg = item.IsPaused ? "송신자 일시정지 해제 (수신자 일시정지 유지 중)" : "송신자가 전송을 재개함";
                                        item.Status = nextStatus;
                                        Log($"[송신자 전송 재개] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' ({item.FileName}) - {nextMsg}");
                                        RaiseProgress(item, chunkSize, nextStatus, nextMsg, null);
                                        continue;
                                    }
                                    else if (dataFrame.Command == P2PCommand.Cancel)
                                    {
                                        item.IsCancelled = true;
                                        throw new OperationCanceledException("송신자가 전송을 취소했습니다.");
                                    }
                                    else if (dataFrame.Command == P2PCommand.Error)
                                    {
                                        try { await partFs.FlushAsync(CancellationToken.None).ConfigureAwait(false); } catch { }
                                        ParseServerErrorAndNotify(dataFrame.GetPayloadText(), item.ChId, item.MsgId, item.PeerId, item.PeerName, out P2PErrorCode ec, out string em);

                                        item.LastErrorCode = ec;
                                        item.LastErrorMessage = em;
                                        item.Status = ec == P2PErrorCode.NetworkDisconnected
                                            ? TransferStatus.Disconnected
                                            : (ec == P2PErrorCode.FileExpired ? TransferStatus.Expired : TransferStatus.Error);
                                        if (ec == P2PErrorCode.FileExpired) item.ExpireTimeUtc = DateTime.UtcNow.AddSeconds(-1);

                                        string detailMsg = ec == P2PErrorCode.NetworkDisconnected
                                            ? $"{em} (현재까지 받은 진행률: {item.ProgressPercentage:0.0}%, {item.CurrentChunkIndex}/{item.TotalChunks} 패킷 보관됨 - 재접속 시 이어받기 가능)"
                                            : em;
                                        item.LastErrorMessage = detailMsg;
                                        RaiseProgress(item, chunkSize, item.Status, detailMsg, null, ec);
                                        return;
                                    }
                                }

                                // 스트리밍 순서 무결성 확인
                                if (dataFrame.ChunkIndex != chunkIdx)
                                {
                                    string orderErr = $"패킷 순서 불일치 감지 (기대:#{chunkIdx}, 수신:#{dataFrame.ChunkIndex})";
                                    RaiseError(P2PErrorCode.ProtocolError, item.ChId, item.MsgId, item.PeerId, item.PeerName, orderErr);
                                    throw new InvalidDataException(orderErr);
                                }

                                byte[] chunkData = dataFrame.Payload;
                                if (chunkData != null && chunkData.Length > 0)
                                {
                                    await partFs.WriteAsync(chunkData, 0, chunkData.Length, ct).ConfigureAwait(false);
                                }

                                int doneCount = chunkIdx + 1;
                                item.CurrentChunkIndex = doneCount;

                                // 일시정지 직전에 TCP 버퍼에 남아있던 잔여 패킷을 기록한 경우에도 일시정지 상태를 유지함
                                if (item.IsPaused || item.IsPausedBySender)
                                {
                                    await partFs.FlushAsync(ct).ConfigureAwait(false);
                                    item.Status = item.IsPausedBySender ? TransferStatus.PausedBySender : TransferStatus.Paused;
                                    continue;
                                }

                                item.Status = TransferStatus.Transferring;

                                // 0.5초(500ms, ProgressIntervalMs) 간격 또는 세션 첫 패킷 / 마지막 패킷일 때만 이벤트 및 로그 업데이트
                                long nowTicks = DateTime.UtcNow.Ticks;
                                double elapsedMs = (nowTicks - item.LastProgressTick) / (double)TimeSpan.TicksPerMillisecond;
                                bool shouldNotify = (chunkIdx == startChunk) || (doneCount == item.TotalChunks) || (elapsedMs >= ProgressIntervalMs);

                                if (shouldNotify)
                                {
                                    item.LastProgressTick = nowTicks;
                                    await partFs.FlushAsync(ct).ConfigureAwait(false);

                                    string resumeNote = startChunk > 0 ? $" [이어받기:{startChunk}번~]" : "";
                                    Log($"[패킷 수신] <- 사번:{item.PeerId}({item.PeerName}) | chID:{item.ChId} | msgID:{item.MsgId} ({item.FileName}) | 패킷 {doneCount}/{item.TotalChunks} ({item.ProgressPercentage:0.0}%){resumeNote}");
                                    RaiseProgress(item, chunkSize, TransferStatus.Transferring, $"수신 중 ({doneCount}/{item.TotalChunks})", null);
                                }
                            }

                            await partFs.FlushAsync(ct).ConfigureAwait(false);
                        }

                        // 5. 파일 병합(Merge) 완료: ".part" -> 최종 파일명
                        item.Status = TransferStatus.Merging;
                        RaiseProgress(item, chunkSize, TransferStatus.Merging, "파일 병합 중...", null);

                        if (File.Exists(finalFilePath))
                        {
                            string uniqueName = GetUniqueAvailableFileName(targetDir, desiredFileName);
                            finalFilePath = Path.Combine(targetDir, uniqueName);
                            item.FileName = uniqueName;
                        }

                        File.Move(partFilePath, finalFilePath);

                        item.SavedFilePath = finalFilePath;
                        item.Status = TransferStatus.Completed;

                        // 송신자에게 완료(FileCompleted) 통보
                        await SendControlAsync(item, P2PCommand.FileCompleted, item.TotalChunks).ConfigureAwait(false);

                        Log($"[수신 완료] 사번:{item.PeerId}({item.PeerName}) | chID:'{item.ChId}' | msgID:'{item.MsgId}' -> 저장 완료: {finalFilePath}");
                        RaiseProgress(item, chunkSize, TransferStatus.Completed, "수신 완료", finalFilePath);
                    }
                }
                catch (OperationCanceledException)
                {
                    if (item.IsCancelled)
                    {
                        item.Status = TransferStatus.Cancelled;
                        CleanupTempPartFile(partFilePath);
                        Log($"[취소 완료] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 임시 파일(.part) 삭제됨.");
                        RaiseProgress(item, chunkSize, TransferStatus.Cancelled, "취소됨", null);
                    }
                    else if (item.IsTerminatedByControl)
                    {
                        item.CurrentChunkIndex = GetSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.FileSize, item.TotalChunks);
                    }
                    else
                    {
                        int saved = GetSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.FileSize, item.TotalChunks);
                        item.CurrentChunkIndex = saved;
                        item.Status = TransferStatus.Disconnected;
                        string resumeHint = item.IsExpired ? "유효시간 만료로 이어받기 불가" : "다시 수신을 누르면 이어받기됩니다";
                        string cancelMsg = $"송신자와의 연결이 중단되었습니다. (현재까지 받은 진행률: {item.ProgressPercentage:0.0}%, {saved}/{item.TotalChunks} 패킷 보관됨 - {resumeHint})";
                        item.LastErrorCode = P2PErrorCode.NetworkDisconnected;
                        item.LastErrorMessage = cancelMsg;
                        RaiseError(P2PErrorCode.NetworkDisconnected, item.ChId, item.MsgId, item.PeerId, item.PeerName, cancelMsg);
                        RaiseProgress(item, chunkSize, TransferStatus.Disconnected, cancelMsg, null, P2PErrorCode.NetworkDisconnected);
                    }
                }
                catch (Exception ex)
                {
                    if (item.IsCancelled)
                    {
                        item.Status = TransferStatus.Cancelled;
                        CleanupTempPartFile(partFilePath);
                        Log($"[취소 완료] 사번:{item.PeerId}({item.PeerName}), chID:'{item.ChId}', msgID:'{item.MsgId}' 임시 파일(.part) 삭제됨.");
                        RaiseProgress(item, chunkSize, TransferStatus.Cancelled, "취소됨", null);
                    }
                    else if (item.IsTerminatedByControl)
                    {
                        item.CurrentChunkIndex = GetSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.FileSize, item.TotalChunks);
                    }
                    else
                    {
                        int saved = GetSavedChunkIndexFromPartFile(partFilePath, chunkSize, item.FileSize, item.TotalChunks);
                        item.CurrentChunkIndex = saved;

                        bool isIntegrity = ex is InvalidDataException;
                        bool isDisk = ex is UnauthorizedAccessException;
                        bool isDisconnect = !isIntegrity && !isDisk && (ex is IOException || ex is SocketException || ex.InnerException is SocketException);

                        TransferStatus errStatus = isDisconnect ? TransferStatus.Disconnected : TransferStatus.Error;
                        P2PErrorCode errCode = isIntegrity
                            ? P2PErrorCode.IntegrityCheckFailed
                            : (isDisk ? P2PErrorCode.DiskAccessError : (isDisconnect ? P2PErrorCode.NetworkDisconnected : P2PErrorCode.ProtocolError));

                        string resumeHint = item.IsExpired ? "유효시간 만료로 이어받기 불가" : "다시 수신을 누르면 이어받기됩니다";
                        string errPrefix = isDisconnect ? "네트워크 연결 끊김" : (isIntegrity ? "데이터 무결성/복호화 오류" : (isDisk ? "디스크 접근/저장 오류" : "수신 중 오류"));
                        string errMsg = $"{errPrefix}: {ex.Message} (현재까지 받은 진행률: {item.ProgressPercentage:0.0}%, {saved}/{item.TotalChunks} 패킷 보관됨 - {resumeHint})";

                        item.Status = errStatus;
                        item.LastErrorCode = errCode;
                        item.LastErrorMessage = errMsg;
                        RaiseError(errCode, item.ChId, item.MsgId, item.PeerId, item.PeerName, errMsg, ex);
                        RaiseProgress(item, chunkSize, errStatus, errMsg, null, errCode);
                    }
                }
                finally
                {
                    if (ReferenceEquals(item.Client, client))
                    {
                        item.IsPaused = false;
                        item.IsPausedBySender = false;
                        item.Crypto = null;
                        item.Stream = null;
                        item.Client = null;
                    }
                }
            }
        }

        private async Task SendControlAsync(P2PReceiverItem item, P2PCommand cmd, int chunkIndex)
        {
            var stream = item.Stream;
            var crypto = item.Crypto;
            if (stream == null || crypto == null) return;

            await item.WriteLock.WaitAsync().ConfigureAwait(false);
            try
            {
                await FrameStreamHelper.WriteControlFrameAsync(stream, crypto, cmd, chunkIndex, null, CancellationToken.None).ConfigureAwait(false);
            }
            catch { }
            finally
            {
                item.WriteLock.Release();
            }
        }

        /// <summary>
        /// 사용자가 입력한 경로(savePathOrFolder)가 파일명이 포함된 전체 경로(예: C:\Downloads\a.bin)인지
        /// 폴더 경로(예: C:\Downloads)인지 판별하여, 절대 파일 이름으로 폴더를 만들지 않고
        /// 실제 상위 폴더(targetDir)와 저장할 파일명(fileName)으로 분리합니다.
        /// </summary>
        private static void SplitDirectoryAndFileName(string savePathOrFolder, string serverFileName, out string targetDir, out string fileName)
        {
            string cleanPath = P2PFileWatchManager.NormalizePath(savePathOrFolder);
            if (string.IsNullOrWhiteSpace(cleanPath))
            {
                targetDir = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads");
                fileName = serverFileName;
                return;
            }

            string lastSegment = Path.GetFileName(cleanPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
            bool looksLikeFilePath =
                (!string.IsNullOrEmpty(serverFileName) && string.Equals(lastSegment, serverFileName, StringComparison.OrdinalIgnoreCase)) ||
                File.Exists(cleanPath) ||
                File.Exists(cleanPath + ".part") ||
                (!string.IsNullOrEmpty(Path.GetExtension(lastSegment)));

            if (looksLikeFilePath)
            {
                string parentDir = Path.GetDirectoryName(cleanPath);
                targetDir = string.IsNullOrWhiteSpace(parentDir)
                    ? Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "Downloads")
                    : parentDir;
                fileName = !string.IsNullOrWhiteSpace(lastSegment) ? lastSegment : serverFileName;
            }
            else
            {
                targetDir = cleanPath;
                fileName = serverFileName;
            }
        }

        /// <summary>
        /// 다운로드 폴더에 같은 이름의 파일이 이미 있으면 "파일명 (1).확장자", "파일명 (2).확장자"를 붙여서 반환합니다.
        /// 단, 이전에 받다가 중지된 ".part" 파일이 있고 현재 다른 활성 세션이 쓰고 있지 않다면 이어받기를 위해 해당 파일명을 그대로 반환합니다.
        /// </summary>
        private string ResolveTargetFileName(string downloadFolder, string originalFileName, string currentTaskKey)
        {
            lock (_fileNameResolveLock)
            {
                string baseName = Path.GetFileNameWithoutExtension(originalFileName);
                string ext = Path.GetExtension(originalFileName);

                int index = 0;
                while (true)
                {
                    string candidateName = index == 0 ? originalFileName : $"{baseName} ({index}){ext}";
                    string candidateFinalPath = Path.Combine(downloadFolder, candidateName);
                    string candidatePartPath = candidateFinalPath + ".part";

                    // 다른 활성 수신 작업이 현재 이 파일명(또는 .part)을 사용 중인지 확인
                    bool usedByOtherActiveTask = _receiverMap.Values.Any(x =>
                        x.TaskKey != currentTaskKey &&
                        (x.Status == TransferStatus.WaitingQueue || x.Status == TransferStatus.Transferring || x.Status == TransferStatus.Paused || x.Status == TransferStatus.Merging) &&
                        string.Equals(x.SavedFilePath, candidateFinalPath, StringComparison.OrdinalIgnoreCase));

                    if (usedByOtherActiveTask)
                    {
                        index++;
                        continue;
                    }

                    // 1) 이전에 받다가 중지된 .part 파일이 존재하면 이어받기를 위해 이 이름을 선택
                    if (File.Exists(candidatePartPath))
                    {
                        return candidateName;
                    }

                    // 2) 완성된 파일이 이미 존재하면 덮어쓰지 않고 (1), (2)... 다음 번호로 넘어감
                    if (File.Exists(candidateFinalPath))
                    {
                        index++;
                        continue;
                    }

                    // 3) 사용 가능하고 충돌 없는 파일명 확정
                    return candidateName;
                }
            }
        }

        private string GetUniqueAvailableFileName(string downloadFolder, string originalFileName)
        {
            lock (_fileNameResolveLock)
            {
                string baseName = Path.GetFileNameWithoutExtension(originalFileName);
                string ext = Path.GetExtension(originalFileName);

                int index = 0;
                while (true)
                {
                    string candidateName = index == 0 ? originalFileName : $"{baseName} ({index}){ext}";
                    string candidateFinalPath = Path.Combine(downloadFolder, candidateName);
                    if (!File.Exists(candidateFinalPath))
                    {
                        return candidateName;
                    }
                    index++;
                }
            }
        }

        /// <summary>
        /// 별도의 .idx 파일 없이, "원래파일명.part"의 현재 파일 크기를 패킷 크기(64KB)로 나누어
        /// 기존에 몇 번 패킷까지 정상 수신되었는지 즉시 계산합니다.
        /// </summary>
        private int GetSavedChunkIndexFromPartFile(string partPath, int chunkSize, long totalFileSize, int totalChunks)
        {
            try
            {
                if (string.IsNullOrEmpty(partPath) || !File.Exists(partPath) || chunkSize <= 0)
                    return 0;

                long len = new FileInfo(partPath).Length;
                if (len <= 0) return 0;

                if (totalFileSize > 0 && len >= totalFileSize && totalChunks > 0)
                {
                    return totalChunks;
                }

                int completedChunks = (int)(len / chunkSize);
                if (totalChunks > 0 && completedChunks > totalChunks)
                {
                    return 0;
                }
                return Math.Max(0, completedChunks);
            }
            catch
            {
                return 0;
            }
        }

        private void CleanupTempPartFile(string partPath)
        {
            try { if (!string.IsNullOrEmpty(partPath) && File.Exists(partPath)) File.Delete(partPath); } catch { }
        }

        private void Log(string msg)
        {
            OnLog?.Invoke($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
        }

        private void RaiseError(P2PErrorCode code, string chId, string msgId, string peerId, string peerName, string errorMessage, Exception ex = null)
        {
            Log($"[오류 - {code}] {errorMessage}");
            OnError?.Invoke(this, new P2PErrorEventArgs
            {
                ErrorCode = code,
                ChId = chId,
                MsgId = msgId,
                PeerId = peerId,
                PeerName = peerName,
                ErrorMessage = errorMessage,
                Exception = ex
            });
        }

        private void RaiseProgress(P2PReceiverItem item, int chunkSize, TransferStatus status, string message, string savedPath, P2PErrorCode errorCode = P2PErrorCode.None)
        {
            long transferred = Math.Min(item.FileSize, (long)item.CurrentChunkIndex * chunkSize);
            OnProgress?.Invoke(this, new TransferProgressEventArgs
            {
                SessionKey = item.TaskKey,
                ChId = item.ChId,
                MsgId = item.MsgId,
                FileName = item.FileName ?? item.MsgId,
                PeerId = item.PeerId,
                PeerName = item.PeerName,
                CurrentChunkIndex = item.CurrentChunkIndex,
                TotalChunks = item.TotalChunks,
                ChunkSize = chunkSize,
                TransferredBytes = transferred,
                TotalBytes = item.FileSize,
                Status = status,
                ErrorCode = errorCode,
                ExpireTimeUtc = item.ExpireTimeUtc,
                Message = message,
                SavedFilePath = savedPath
            });
        }

        public void Dispose()
        {
            foreach (var kv in _receiverMap)
            {
                try { kv.Value.Cts?.Cancel(); } catch { }
            }
            _receiverMap.Clear();
        }
    }
}
